package core

import "testing"

func TestValidateSegment(t *testing.T) {
	for _, tc := range []struct {
		name, expr string
		valid      bool
	}{
		{"attributes", "lower(subscribers.attribs->>'city') = 'london'", true},
		{"timestamps", "created_at < now() - interval '7 days'", true},
		{"membership", "EXISTS (SELECT 1 FROM subscriber_lists sl WHERE sl.subscriber_id = subscribers.id)", true},
		{"builtin syntax", "extract(year from now()) = 2026", true},
		{"retired table", "EXISTS (SELECT 1 FROM public.subscribers)", false},
		{"non-allowlisted table", "EXISTS (SELECT 1 FROM settings)", false},
		{"server function", "pg_read_file('/etc/hostname') IS NULL", false},
		{"second statement", "true); SELECT 2 WHERE (true", false},
		{"escaped predicate", "true) UNION SELECT 1 WHERE (true", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateSegment(tc.expr); (err == nil) != tc.valid {
				t.Fatalf("validateSegment() = %v, valid = %t", err, tc.valid)
			}
		})
	}
}
