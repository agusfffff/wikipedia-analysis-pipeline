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

// RawArticle represents the input structure from the Kaggle Wikipedia dataset.
type RawArticle struct {
	URL          string
	Name         string
	DateModified string
	InLanguage   string
	Sections     string
	ImageURL     string
	Abstract     string
}

// ToArticle converts a raw article into a pipeline article.
func (r *RawArticle) ToArticle() Article {
	return Article{
		URL:          r.URL,
		Name:         r.Name,
		DateModified: r.DateModified,
		Language:     r.InLanguage,
		Sections:     r.Sections,
		ImageURL:     r.ImageURL,
		Abstract:     r.Abstract,
	}
}
