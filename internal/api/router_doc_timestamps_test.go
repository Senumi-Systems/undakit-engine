package api

import (
	"testing"

	"github.com/senumi-systems/undakit-engine/internal/doctype"
)

func TestDocToMapIncludesCreationAndModificationTimes(t *testing.T) {
	doc := doctype.NewDocument("Sales Order")
	doc.Name = "ORD-1"
	doc.Set("creation", "2026-12-29T10:00:00Z")
	doc.Set("modified", "2026-12-29T10:05:00Z")

	got := docToMap(doc, &doctype.DocType{Name: "Sales Order"}, nil, nil)
	if got["creation"] != "2026-12-29T10:00:00Z" {
		t.Fatalf("creation = %#v, want persisted creation timestamp", got["creation"])
	}
	if got["modified"] != "2026-12-29T10:05:00Z" {
		t.Fatalf("modified = %#v, want persisted modification timestamp", got["modified"])
	}
}
