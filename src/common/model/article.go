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
	ContentURL string `json:"content_url"`
	Identifier int64  `json:"identifier"`
	Width      int64  `json:"width"`
	Height     int64  `json:"height"`
}

// RawLanguage represents the language nested struct in the raw Wikipedia dataset.
type RawLanguage struct {
	Identifier string `json:"identifier"`
}

// RawArticle represents the 19 raw fields from the Kaggle Wikipedia dataset (schema.json).
type RawArticle struct {
	Abstract           string      `json:"abstract"`
	AdditionalEntities string      `json:"additional_entities"`
	DateCreated        string      `json:"date_created"`
	DateModified       string      `json:"date_modified"`
	Description        string      `json:"description"`
	Event              string      `json:"event"`
	Identifier         int64       `json:"identifier"`
	Image              RawImage    `json:"image"`
	InLanguage         RawLanguage `json:"in_language"`
	Infoboxes          string      `json:"infoboxes"`
	IsPartOf           string      `json:"is_part_of"`
	License            string      `json:"license"`
	MainEntity         string      `json:"main_entity"`
	Name               string      `json:"name"`
	References         string      `json:"references"`
	Sections           string      `json:"sections"`
	Tables             string      `json:"tables"`
	URL                string      `json:"url"`
	Version            string      `json:"version"`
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
