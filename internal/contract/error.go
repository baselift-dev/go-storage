package contract

// Error is the historical REST error body used by Supabase Storage. Most
// compatibility routes intentionally expose the semantic status as a string in
// the payload even when the outer HTTP status remains 400.
type Error struct {
	StatusCode string `json:"statusCode"`
	Error      string `json:"error"`
	Message    string `json:"message"`
	Code       string `json:"code,omitempty"`
}
