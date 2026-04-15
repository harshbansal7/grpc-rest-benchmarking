// Package model defines the JSON-serializable types that mirror the NASA
// meteorite landings open dataset format. Fields are intentionally kept as
// strings where the source JSON uses quoted numbers to ensure lossless
// round-tripping through JSON encoding/decoding.
package model

// GeoLocation is a GeoJSON-style point geometry.
type GeoLocation struct {
	Type        string    `json:"type"`
	Coordinates []float64 `json:"coordinates"`
}

// MeteoriteLanding is a single record from the NASA meteorite landings dataset.
type MeteoriteLanding struct {
	ID          string       `json:"id"`
	Name        string       `json:"name"`
	Fall        string       `json:"fall"`
	GeoLocation *GeoLocation `json:"geolocation,omitempty"`
	// Mass is stored as a string because the source dataset quotes numeric fields.
	Mass     string `json:"mass,omitempty"`
	NameType string `json:"nametype"`
	RecClass string `json:"recclass"`
	RecLAT   string `json:"reclat"`
	RecLONG  string `json:"reclong"`
	// Year is an RFC-3339 timestamp string (only the year portion is meaningful).
	Year string `json:"year,omitempty"`
}
