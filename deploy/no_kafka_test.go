package deploy

import (
	"os"
	"strings"
	"testing"
)

// Kafka publishing was removed because no live deploy used it. This keeps it out.
func TestNoKafkaLeftInModule(t *testing.T) {
	raw, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	for _, banned := range []string{"franz-go", "kadm"} {
		if strings.Contains(string(raw), banned) {
			t.Errorf("go.mod still requires %s", banned)
		}
	}
	if _, err := os.Stat("../internal/events"); err == nil {
		t.Error("internal/events still exists")
	}
}
