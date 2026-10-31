package model

// Article represents the 7 Wikipedia article fields used across all queries.
type Article struct {
	URL          string
	Name         string
	DateModified string
	Language     string
	Sections     string
	ImageURL     string
	Abstract     string
}

// RawImage represents the image nested struct in the raw Wikipedia dataset.
type RawImage struct {
	ContentURL string `json:"content_url" parquet:"content_url"`
	Identifier int64  `json:"identifier" parquet:"identifier"`
	Width      int64  `json:"width" parquet:"width"`
	Height     int64  `json:"height" parquet:"height"`
}

// RawLanguage represents the language nested struct in the raw Wikipedia dataset.
type RawLanguage struct {
	Identifier string `json:"identifier" parquet:"identifier"`
}

// RawArticle represents the 19 raw fields from the Kaggle Wikipedia dataset (schema.json).
type RawArticle struct {
	Abstract           string      `json:"abstract" parquet:"abstract"`
	AdditionalEntities string      `json:"additional_entities" parquet:"additional_entities"`
	DateCreated        string      `json:"date_created" parquet:"date_created"`
	DateModified       string      `json:"date_modified" parquet:"date_modified"`
	Description        string      `json:"description" parquet:"description"`
	Event              string      `json:"event" parquet:"event"`
	Identifier         int64       `json:"identifier" parquet:"identifier"`
	Image              RawImage    `json:"image" parquet:"image"`
	InLanguage         RawLanguage `json:"in_language" parquet:"in_language"`
	Infoboxes          string      `json:"infoboxes" parquet:"infoboxes"`
	IsPartOf           string      `json:"is_part_of" parquet:"is_part_of"`
	License            string      `json:"license" parquet:"license"`
	MainEntity         string      `json:"main_entity" parquet:"main_entity"`
	Name               string      `json:"name" parquet:"name"`
	References         string      `json:"references" parquet:"references"`
	Sections           string      `json:"sections" parquet:"sections"`
	Tables             string      `json:"tables" parquet:"tables"`
	URL                string      `json:"url" parquet:"url"`
	Version            string      `json:"version" parquet:"version"`
}

// ToArticle converts a raw 19-field article into a 7-field pipeline article.
func (r *RawArticle) ToArticle() Article {
	return Article{
		URL:          r.URL,
		Name:         r.Name,
		DateModified: r.DateModified,
		Language:     r.InLanguage.Identifier,
		Sections:     r.Sections,
		ImageURL:     r.Image.ContentURL,
		Abstract:     r.Abstract,
	}
}
