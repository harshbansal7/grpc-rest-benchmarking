// Package loader handles reading the JSON dataset from disk and converting
// it to both the JSON model type and the protobuf wire type.
package loader

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc/examples/benchmark/internal/model"
	pb "google.golang.org/grpc/examples/benchmark/pb/meteorite"
)

// LoadJSON reads the meteorite landings JSON file at path and returns a slice
// of model.MeteoriteLanding records. The caller owns the returned slice.
func LoadJSON(path string) ([]model.MeteoriteLanding, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("loader: read %q: %w", path, err)
	}
	var landings []model.MeteoriteLanding
	if err := json.Unmarshal(raw, &landings); err != nil {
		return nil, fmt.Errorf("loader: unmarshal JSON: %w", err)
	}
	return landings, nil
}

// ToProtoList converts a slice of JSON model records into a protobuf
// MeteoriteLandingList, parsing the string-typed numeric fields as needed.
func ToProtoList(landings []model.MeteoriteLanding) *pb.MeteoriteLandingList {
	list := &pb.MeteoriteLandingList{
		Landings: make([]*pb.MeteoriteLanding, 0, len(landings)),
	}
	for _, l := range landings {
		list.Landings = append(list.Landings, toProto(l))
	}
	return list
}

// toProto converts a single model.MeteoriteLanding to its protobuf equivalent.
func toProto(l model.MeteoriteLanding) *pb.MeteoriteLanding {
	id, _ := strconv.ParseUint(l.ID, 10, 32)
	mass, _ := strconv.ParseFloat(l.Mass, 64)
	reclat, _ := strconv.ParseFloat(l.RecLAT, 64)
	reclong, _ := strconv.ParseFloat(l.RecLONG, 64)

	var yearUnix int64
	if l.Year != "" {
		// Source format: "1880-01-01T00:00:00.00Z"
		if t, err := time.Parse(time.RFC3339, l.Year); err == nil {
			yearUnix = t.Unix()
		}
	}

	m := &pb.MeteoriteLanding{
		Id:       uint32(id),
		Name:     l.Name,
		Fall:     l.Fall,
		Mass:     mass,
		Nametype: l.NameType,
		Recclass: l.RecClass,
		Reclat:   reclat,
		Reclong:  reclong,
		YearUnix: yearUnix,
	}
	if l.GeoLocation != nil && len(l.GeoLocation.Coordinates) > 0 {
		m.Geolocation = &pb.GeoLocation{
			Type:        l.GeoLocation.Type,
			Coordinates: l.GeoLocation.Coordinates,
		}
	}
	return m
}
