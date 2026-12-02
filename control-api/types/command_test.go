package types

import "testing"

func TestCommandRequestValidate(t *testing.T) {
	tests := []struct {
		name    string
		typ     string
		wantErr bool
	}{
		{"ping", "PING", false},
		{"update rate", "UPDATE_RATE", false},
		{"shutdown", "SHUTDOWN", false},
		{"unknown type", "LAUNCH", true},
		{"empty type", "", true},
		{"lowercase rejected", "ping", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := (&CommandRequest{Type: tt.typ}).Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate(%q) error = %v, wantErr %v", tt.typ, err, tt.wantErr)
			}
		})
	}
}
