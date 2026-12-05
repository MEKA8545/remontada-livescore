package server

import (
	"encoding/json"
	"net/http"

	"github.com/MEKA8545/remontada-livescore/backend/internal/models"
)

func WriteJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func WriteError(w http.ResponseWriter, status int, code, message string) {
	WriteJSON(w, status, models.ErrorResponse{Status: "error", Code: code, Message: message})
}
