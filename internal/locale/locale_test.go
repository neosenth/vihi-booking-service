package locale

import "testing"

func TestNormalizeCanonicalIndiaLocales(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"en":    "en-IN",
		"en-in": "en-IN",
		"en_IN": "en-IN",
		"EN-in": "en-IN",
		"hi":    "hi-IN",
		"ta-IN": "ta-IN",
		"or":    "or-IN",
		"or-IN": "or-IN",
		"or_IN": "or-IN",
	}
	for input, want := range cases {
		if got := Normalize(input, Default); got != want {
			t.Fatalf("Normalize(%q) = %q, want %q", input, got, want)
		}
	}
}
