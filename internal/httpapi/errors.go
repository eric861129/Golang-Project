package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/eric861129/Golang-Project/internal/domain"
)

var errNoRoute = errors.New("no such route")

// badRequest is a request that could not be read.
type badRequest struct{ detail string }

func (e *badRequest) Error() string { return e.detail }

// problem is an RFC 9457 problem document.
type problem struct {
	Type      string       `json:"type"`
	Title     string       `json:"title"`
	Status    int          `json:"status"`
	Detail    string       `json:"detail,omitempty"`
	RequestID string       `json:"request_id,omitempty"`
	Errors    []fieldError `json:"errors,omitempty"`
}

type fieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// writeError is the only place where errors become status codes.
func (a *api) writeError(w http.ResponseWriter, r *http.Request, err error) {
	if fields := validationErrors(err); len(fields) > 0 {
		writeProblem(w, r, http.StatusUnprocessableEntity, "Some fields are invalid.", fields)
		return
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeProblem(w, r, http.StatusRequestEntityTooLarge, "The request body is too large.", nil)
		return
	}
	if bad, ok := errors.AsType[*badRequest](err); ok {
		writeProblem(w, r, http.StatusBadRequest, bad.detail, nil)
		return
	}
	switch {
	case errors.Is(err, errNoRoute):
		writeProblem(w, r, http.StatusNotFound, "This route does not exist.", nil)
	case errors.Is(err, domain.ErrNotFound):
		writeProblem(w, r, http.StatusNotFound, "The resource does not exist.", nil)
	case errors.Is(err, domain.ErrIdempotencyConflict):
		writeProblem(w, r, http.StatusConflict, "This idempotency key was already used with a different event.", nil)
	case errors.Is(err, domain.ErrNotReplayable):
		writeProblem(w, r, http.StatusConflict, "Only succeeded or dead deliveries can be replayed.", nil)
	default:
		// Clients get the request ID, the log gets the cause.
		a.log.Error("request failed", "request_id", requestID(r.Context()), "error", err)
		writeProblem(w, r, http.StatusInternalServerError, "", nil)
	}
}

// validationErrors collects every ValidationError in a tree of joined errors.
func validationErrors(err error) []fieldError {
	var fields []fieldError
	switch e := err.(type) { //nolint:errorlint // walks the tree node by node
	case *domain.ValidationError:
		fields = append(fields, fieldError{Field: e.Field, Message: e.Message})
	case interface{ Unwrap() []error }:
		for _, inner := range e.Unwrap() {
			fields = append(fields, validationErrors(inner)...)
		}
	}
	return fields
}

func writeProblem(w http.ResponseWriter, r *http.Request, status int, detail string, fields []fieldError) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem{
		Type: "about:blank", Title: http.StatusText(status), Status: status,
		Detail: detail, RequestID: requestID(r.Context()), Errors: fields,
	})
}
