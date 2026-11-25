package transport

import (
	"testing"
)

func TestHintContract(t *testing.T) {
	valid := `{"v":1,"command":"00000000000000000000000000000000","device":"fake","owner":"legacy","epoch":1,"order":2}`
	result, err := Decode([]byte(valid))
	if err != nil || result.Epoch != 1 || result.Order != 2 {
		t.Fatalf("valid legacy hint: %+v %v", result, err)
	}
	for _, text := range []string{
		valid + "{}",
		`{"v":2,"command":"00000000000000000000000000000000","device":"fake","owner":"legacy","epoch":1,"order":2}`,
		`{"v":1,"command":"00000000000000000000000000000000","device":"fake","owner":"other","epoch":1,"order":2}`,
		`{"v":1,"command":"00000000000000000000000000000000","device":"fake","owner":"modern","epoch":1,"order":2,"proof":"shortcut"}`,
	} {
		if _, err := Decode([]byte(text)); err == nil {
			t.Fatalf("accepted invalid hint: %s", text)
		}
	}
}
