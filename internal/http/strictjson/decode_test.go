package strictjson_test

import (
	"strings"
	"testing"

	"github.com/nedarixxx/template/internal/http/strictjson"
)

type samplePayload struct {
	Coordinates *struct {
		Latitude  *float64 `json:"latitude"`
		Longitude *float64 `json:"longitude"`
	} `json:"coordinates"`
}

func TestDecode(t *testing.T) {
	t.Run("valid json", func(t *testing.T) {
		var dst samplePayload
		err := strictjson.Decode(strings.NewReader(`{"coordinates":{"latitude":10,"longitude":20}}`), &dst)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if dst.Coordinates == nil || *dst.Coordinates.Latitude != 10 || *dst.Coordinates.Longitude != 20 {
			t.Fatalf("unexpected decoded value: %+v", dst)
		}
	})

	t.Run("rejects case mismatch field", func(t *testing.T) {
		var dst samplePayload
		err := strictjson.Decode(strings.NewReader(`{"coordinates":{"latitude":10,"Latitude":20,"longitude":30}}`), &dst)
		if err == nil {
			t.Fatalf("expected error for wrong-case field")
		}
	})

	t.Run("rejects duplicate exact field", func(t *testing.T) {
		var dst samplePayload
		err := strictjson.Decode(strings.NewReader(`{"coordinates":{"latitude":10,"latitude":20,"longitude":30}}`), &dst)
		if err == nil {
			t.Fatalf("expected error for duplicate field")
		}
	})

	t.Run("rejects trailing data", func(t *testing.T) {
		var dst samplePayload
		err := strictjson.Decode(strings.NewReader(`{"coordinates":{"latitude":10,"longitude":20}}{}`), &dst)
		if err == nil {
			t.Fatalf("expected error for trailing data")
		}
	})

	t.Run("rejects empty body", func(t *testing.T) {
		var dst samplePayload
		err := strictjson.Decode(strings.NewReader(""), &dst)
		if err == nil {
			t.Fatalf("expected error for empty body")
		}
	})
}
