package vector

import "testing"

func TestDeriveDatabaseURL(t *testing.T) {
	derived, err := DeriveDatabaseURL("postgresql://user:pass@db.example:5432/postgres?sslmode=require&application_name=storage")
	if err != nil {
		t.Fatal(err)
	}
	if derived != "postgresql://user:pass@db.example:5432/storage_vectors?sslmode=require&application_name=storage" {
		t.Fatalf("derived URL = %q", derived)
	}
	for _, invalid := range []string{"", "host=db dbname=postgres", "https://db.example/postgres", "postgresql:///postgres", "postgresql://db/postgres#fragment"} {
		if _, err := DeriveDatabaseURL(invalid); err == nil {
			t.Fatalf("DeriveDatabaseURL(%q) unexpectedly succeeded", invalid)
		}
	}
}
