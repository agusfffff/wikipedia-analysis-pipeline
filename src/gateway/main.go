package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/progress"
	"tp-wikimedia/common/ready"
	"tp-wikimedia/common/state"
)

// Config holds the configuration parameters for the Gateway service.
type Config struct {
	GatewayID       string
	Port            string
	RabbitHost      string
	RabbitPort      int
	ArticlesQueue   string
	ResultsExchange string
	ControlExchange string
	ParserQuantity  int
}

func getEnvOrDefault(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func loadConfig() Config {
	rabbitPort, err := strconv.Atoi(getEnvOrDefault("RABBIT_PORT", "5672"))
	if err != nil {
		rabbitPort = 5672
	}
	parserQty, err := strconv.Atoi(getEnvOrDefault("PARSER_QUANTITY", "1"))
	if err != nil || parserQty <= 0 {
		parserQty = 1
	}

	return Config{
		GatewayID:       getEnvOrDefault("GATEWAY_ID", "gateway_1"),
		Port:            getEnvOrDefault("GATEWAY_PORT", "8001"),
		RabbitHost:      getEnvOrDefault("RABBIT_HOST", "rabbitmq"),
		RabbitPort:      rabbitPort,
		ArticlesQueue:   getEnvOrDefault("ARTICLES_QUEUE", "articles"),
		ResultsExchange: getEnvOrDefault("RESULTS_EXCHANGE", "results"),
		ControlExchange: getEnvOrDefault("CONTROL_EXCHANGE", "gateway_control"),
		ParserQuantity:  parserQty,
	}
}

// ResultsConsumerFactory creates a RabbitMQ consumer bound to a specific clientID's
// routing key on the results exchange.
type ResultsConsumerFactory func(clientID string) (middleware.Middleware, error)

// Server manages the Gateway network listeners, active client sessions, and RabbitMQ middleware.
type Server struct {
	config                 Config
	sessionManager         *SessionManager
	articlesProducer       middleware.Middleware
	controlMiddleware      middleware.Middleware
	resultsConsumerFactory ResultsConsumerFactory
	ingestionHandler       *IngestionHandler
	resultHandler          *ResultHandler
	listener               net.Listener
	wg                     sync.WaitGroup
	shutdownOnce           sync.Once
	isShuttingDown         bool
	mu                     sync.Mutex
	probeMu                sync.Mutex
}

// NewServer creates a new Gateway Server connected to RabbitMQ.
func NewServer(cfg Config) (*Server, error) {
	connSettings := middleware.ConnSettings{
		Hostname: cfg.RabbitHost,
		Port:     cfg.RabbitPort,
	}

	// 1. Articles Direct Exchange Producer (routes deterministically to each parser replica's exclusive queue)
	articlesProducer, err := middleware.CreateExchangeMiddleware(cfg.ArticlesQueue, nil, connSettings)
	if err != nil {
		return nil, fmt.Errorf("failed to create articles queue middleware: %w", err)
	}

	// 2. Gateway Control Fanout Exchange (replicates session progress across gateways)
	controlQueue := cfg.ControlExchange + "_" + cfg.GatewayID
	controlMiddleware, err := middleware.CreateFanoutExchangeMiddleware(cfg.ControlExchange, controlQueue, connSettings)
	if err != nil {
		_ = articlesProducer.Close()
		return nil, fmt.Errorf("failed to create gateway control middleware: %w", err)
	}

	// 3. Per-client Results Exchange Consumer Factory (Direct Exchange bound to clientID)
	factory := func(clientID string) (middleware.Middleware, error) {
		return middleware.CreateExchangeMiddleware(cfg.ResultsExchange, []string{clientID}, connSettings)
	}

	srv := NewServerWithFactory(cfg, articlesProducer, factory)
	srv.controlMiddleware = controlMiddleware
	if err := srv.sessionManager.EnablePersistence(state.ResolveDir(cfg.GatewayID, 0), controlMiddleware); err != nil {
		log.Printf("[Gateway %s] Warning: failed to initialize session persistence: %v", cfg.GatewayID, err)
	}
	return srv, nil
}

// NewServerWithMiddleware constructs a Server using existing middleware instances (useful for testing and injection).
func NewServerWithMiddleware(cfg Config, articlesProducer middleware.Middleware, resultsConsumer middleware.Middleware) *Server {
	return NewServerWithFactory(cfg, articlesProducer, func(_ string) (middleware.Middleware, error) {
		return resultsConsumer, nil
	})
}

// NewServerWithFactory constructs a Server using an articles producer and a per-client results consumer factory.
func NewServerWithFactory(cfg Config, articlesProducer middleware.Middleware, resultsConsumerFactory ResultsConsumerFactory) *Server {
	sessionManager := NewSessionManager()
	ingestionHandler := NewIngestionHandler(articlesProducer, cfg.GatewayID, sessionManager)
	if cfg.ParserQuantity > 0 {
		ingestionHandler.SetParserQuantity(cfg.ParserQuantity)
	}
	resultHandler := NewResultHandler(sessionManager)

	srv := &Server{
		config:                 cfg,
		sessionManager:         sessionManager,
		articlesProducer:       articlesProducer,
		resultsConsumerFactory: resultsConsumerFactory,
		ingestionHandler:       ingestionHandler,
		resultHandler:          resultHandler,
	}
	resultHandler.SetAbortHandler(func(cid string) {
		if srv.isShuttingDownNow() {
			srv.sessionManager.Remove(cid)
			return
		}
		srv.AbortClient(cid)
	})
	return srv
}

func (s *Server) isShuttingDownNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isShuttingDown
}

// AbortClient cleans up all gateway resources for a disconnected client and
// broadcasts MsgClientAbort to every parser replica so the pipeline drops its state.
func (s *Server) AbortClient(clientID string) {
	if !s.sessionManager.MarkAborted(clientID) {
		return
	}
	nParsers := s.config.ParserQuantity
	if nParsers <= 0 {
		nParsers = 1
	}
	log.Printf("[Gateway %s] event=CLIENT_ABORT_STARTED client=%s targets=parser(1..%d) msg=\"Client disconnected; aborting and cleaning up pipeline\"",
		s.config.GatewayID, clientID, nParsers)

	if s.config.RabbitHost != "" && s.config.ResultsExchange != "" {
		connSettings := middleware.ConnSettings{Hostname: s.config.RabbitHost, Port: s.config.RabbitPort}
		_ = middleware.DeleteQueueIfExists(s.config.ResultsExchange+"."+clientID, connSettings)
	}

	if s.articlesProducer != nil {
		abortMsg, err := inner.SerializeClientAbort(clientID)
		if err != nil {
			log.Printf("[Gateway %s] Failed to serialize ClientAbort for %s: %v", s.config.GatewayID, clientID, err)
			return
		}
		for r := 1; r <= nParsers; r++ {
			if err := s.articlesProducer.SendWithKey(*abortMsg, strconv.Itoa(r)); err != nil {
				log.Printf("[Gateway %s] Failed to publish ClientAbort for %s to parser %d: %v", s.config.GatewayID, clientID, r, err)
			}
		}
	}
}

// Start begins listening for TCP client connections and consuming cross-gateway control syncs.
func (s *Server) Start() error {
	addr := ":" + s.config.Port
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to start TCP listener on %s: %w", addr, err)
	}
	s.listener = listener
	log.Printf("[Gateway %s] Listening on TCP %s", s.config.GatewayID, addr)

	if s.controlMiddleware != nil {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			err := s.controlMiddleware.StartConsuming(func(msg middleware.Message, ack, nack func()) {
				snap, err := DeserializeSessionSync(msg)
				if err != nil {
					log.Printf("[Gateway %s] Invalid session sync message: %v", s.config.GatewayID, err)
					ack()
					return
				}
				s.sessionManager.ApplyRemoteSync(snap)
				ack()
			})
			if err != nil {
				log.Printf("[Gateway %s] Control consumer stopped: %v", s.config.GatewayID, err)
			}
		}()
	}

	// Accept loop for incoming client connections
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			shuttingDown := s.isShuttingDown
			s.mu.Unlock()
			if shuttingDown {
				break
			}
			log.Printf("[Gateway %s] Error accepting connection: %v", s.config.GatewayID, err)
			continue
		}

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.handleClient(c)
		}(conn)
	}

	return nil
}

func (s *Server) handleClient(conn net.Conn) {
	// Set read deadline for initial handshake
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))

	br := bufio.NewReaderSize(conn, 128*1024)

	msgType, err := external.ReadMsgType(br)
	if err != nil {
		if !errors.Is(err, io.EOF) {
			log.Printf("[Gateway %s] Error reading message type from %s: %v", s.config.GatewayID, conn.RemoteAddr(), err)
		}
		_ = conn.Close()
		return
	}

	var clientID string
	var firstBatchIsPending bool
	var pendingRawBatch []model.RawArticle
	var pendingBatchDiskBytes uint64
	var pendingBatchSeq uint32

	switch msgType {
	case external.MsgClientHandshake:
		id, err := external.ReadClientHandshake(br)
		if err != nil {
			log.Printf("[Gateway %s] Handshake read error from %s: %v", s.config.GatewayID, conn.RemoteAddr(), err)
			_ = conn.Close()
			return
		}
		clientID = strings.TrimSpace(id)
		if clientID == "" {
			clientID = fmt.Sprintf("%s:client-%d", s.config.GatewayID, time.Now().UnixNano())
		}
		_ = conn.SetDeadline(time.Time{})

	case external.MsgArticleBatch:
		// Client directly streamed first batch without handshake; generate client ID
		rawBatch, diskBytes, batchSeq, err := external.ReadArticleBatchWithSeq(br)
		if err != nil {
			log.Printf("[Gateway %s] Error reading first batch from %s: %v", s.config.GatewayID, conn.RemoteAddr(), err)
			_ = conn.Close()
			return
		}
		clientID = fmt.Sprintf("%s:client-%d", s.config.GatewayID, time.Now().UnixNano())
		firstBatchIsPending = true
		pendingRawBatch = rawBatch
		pendingBatchDiskBytes = diskBytes
		pendingBatchSeq = batchSeq
		_ = conn.SetDeadline(time.Time{})

	case external.MsgRouterStatusProbe:
		s.handleRouterProbe(conn, br)
		return

	default:
		log.Printf("[Gateway %s] Unexpected initial message type %v from %s", s.config.GatewayID, msgType, conn.RemoteAddr())
		_ = conn.Close()
		return
	}

	session := s.sessionManager.Register(clientID, conn, br)
	cleanupOnDisconnect := func() {
		if cur, ok := s.sessionManager.Get(clientID); !ok || cur != session {
			return
		}
		if session.AllQueriesCompleted() || session.IsDraining() || s.isShuttingDownNow() {
			s.sessionManager.Remove(clientID)
		} else {
			s.AbortClient(clientID)
		}
	}

	var resultsConsumer middleware.Middleware
	if s.resultsConsumerFactory != nil {
		var err error
		resultsConsumer, err = s.resultsConsumerFactory(clientID)
		if err != nil {
			log.Printf("[Gateway %s] Failed to create results consumer for %s: %v", s.config.GatewayID, clientID, err)
			s.sessionManager.Remove(clientID)
			return
		}
		session.SetResultsConsumer(resultsConsumer)
	}

	if msgType == external.MsgClientHandshake {
		// Acknowledge handshake only after the client's results queue is declared and bound
		if err := session.WriteSafe(external.WriteAck); err != nil {
			log.Printf("[Gateway %s] Failed to send handshake ACK to %s: %v", s.config.GatewayID, clientID, err)
			cleanupOnDisconnect()
			return
		}
	}

	if resultsConsumer != nil {
		s.wg.Add(1)
		go func(cid string, rc middleware.Middleware) {
			defer s.wg.Done()
			if err := s.resultHandler.StartConsumingResults(rc); err != nil {
				log.Printf("[Gateway %s] Results consumer stopped for %s: %v", s.config.GatewayID, cid, err)
			}
		}(clientID, resultsConsumer)
	}

	log.Printf("[Gateway %s] Client session registered: %s (remote: %s)", s.config.GatewayID, clientID, conn.RemoteAddr())

	// If there was an already-read first batch, process it now
	if firstBatchIsPending {
		if err := s.ingestionHandler.ProcessBatchWithSeq(session, pendingRawBatch, pendingBatchSeq, pendingBatchDiskBytes); err != nil {
			log.Printf("[Gateway %s] Error processing initial batch for %s: %v", s.config.GatewayID, clientID, err)
			cleanupOnDisconnect()
			return
		}
	}

	// Stream rest of ingestion batches until MsgEndOfRecords
	if err := s.ingestionHandler.HandleClientIngestion(session, int(session.SentBatches())); err != nil {
		if !errors.Is(err, io.EOF) {
			log.Printf("[Gateway %s] Ingestion error for client %s: %v", s.config.GatewayID, clientID, err)
		}
		cleanupOnDisconnect()
		return
	}

	log.Printf("[Gateway %s] Ingestion completed for client %s. Awaiting query results...", s.config.GatewayID, clientID)

	if session.AllQueriesCompleted() {
		_ = session.WriteSafe(external.WriteEndOfClient)
		session.DeleteResultsQueue()
		s.sessionManager.Remove(clientID)
		return
	}

	// While waiting for query results, detect if client terminates or disconnects prematurely
	disconnectCh := make(chan struct{})
	go func() {
		buf := make([]byte, 32)
		for {
			_, readErr := br.Read(buf)
			if readErr != nil {
				cleanupOnDisconnect()
				close(disconnectCh)
				return
			}
		}
	}()

	select {
	case <-session.Done():
	case <-session.RemoteFinished():
		_ = session.WriteSafe(external.WriteEndOfClient)
		session.DeleteResultsQueue()
		s.sessionManager.Remove(clientID)
	case <-disconnectCh:
	}

	log.Printf("[Gateway %s] Session completed for client %s", s.config.GatewayID, clientID)
}

// handleRouterProbe serves a transactional load balancing query from a Router:
// it serializes concurrent router probes via probeMu, reports this Gateway's current
// remaining bytes and active clients, and awaits the Router's commit/release decision
// (bounded by a 500ms socket deadline so a crashed Router never blocks the Gateway).
func (s *Server) handleRouterProbe(conn net.Conn, br *bufio.Reader) {
	defer conn.Close()

	s.probeMu.Lock()
	defer s.probeMu.Unlock()

	s.mu.Lock()
	shuttingDown := s.isShuttingDown
	s.mu.Unlock()
	if shuttingDown {
		return
	}

	_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))

	remainingBytes, activeClients := s.sessionManager.RemainingLoad()
	if err := external.WriteRouterStatusResponse(conn, remainingBytes, activeClients); err != nil {
		return
	}

	msgType, err := external.ReadMsgType(br)
	if err != nil || msgType != external.MsgRouterProbeDecision {
		return
	}
	commit, clientID, estimatedBytes, err := external.ReadRouterProbeDecision(br)
	if err != nil {
		return
	}
	if commit {
		s.sessionManager.ReserveClient(clientID, estimatedBytes)
		_ = external.WriteAck(conn)
	}
}

// Shutdown initiates graceful termination of the Gateway server and its connections.
func (s *Server) Shutdown() {
	s.shutdownOnce.Do(func() {
		log.Printf("[Gateway %s] Shutting down server...", s.config.GatewayID)

		s.mu.Lock()
		s.isShuttingDown = true
		s.mu.Unlock()

		// 1. Close TCP listener to stop accepting new connections
		if s.listener != nil {
			_ = s.listener.Close()
		}

		// 2. Stop control consumer loop and signal active sessions to finish their in-flight batch
		if s.controlMiddleware != nil {
			_ = s.controlMiddleware.StopConsuming()
		}
		if s.sessionManager != nil {
			s.sessionManager.DrainAll()
		}

		// 3. Wait briefly for active client handlers to complete their current batch ACK
		waitDone := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(waitDone)
		}()
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
		}

		// 4. Flush final session states to disk & peer gateways, then close remaining sockets
		if s.sessionManager != nil {
			s.sessionManager.Flush()
			s.sessionManager.CloseAll()
		}

		// 5. Close RabbitMQ middlewares
		if s.controlMiddleware != nil {
			_ = s.controlMiddleware.Close()
		}
		if s.articlesProducer != nil {
			_ = s.articlesProducer.Close()
		}

		log.Printf("[Gateway %s] Server shutdown complete.", s.config.GatewayID)
	})
}

func main() {
	cfg := loadConfig()

	progressServer, err := progress.StartFromEnv()
	if err != nil {
		log.Fatalf("[Gateway %s] Failed to start progress server: %v", cfg.GatewayID, err)
	}
	defer progressServer.Close()

	server, err := NewServer(cfg)
	if err != nil {
		log.Fatalf("[Gateway %s] Failed to initialize server: %v", cfg.GatewayID, err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Printf("[Gateway %s] Termination signal received. Initiating shutdown...", cfg.GatewayID)
		server.Shutdown()
	}()

	ready.Mark()
	if err := server.Start(); err != nil && !errors.Is(err, net.ErrClosed) {
		log.Printf("[Gateway %s] Server exited with error: %v", cfg.GatewayID, err)
	}
	// Ensure graceful Shutdown() completes (draining in-flight batches and flushing
	// session state to disk and peer gateways) before main() exits the process.
	server.Shutdown()
}
