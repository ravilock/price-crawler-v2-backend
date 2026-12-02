package responses

type Profile struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	Email string   `json:"email"`
	Roles []string `json:"roles"`
}

type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}
