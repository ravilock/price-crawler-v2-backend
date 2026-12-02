package httpresponse

type Error struct {
	Status int
	Body   any
}

func (e *Error) Error() string { return "HTTP request failed" }

func (e *Error) StatusCode() int { return e.Status }
