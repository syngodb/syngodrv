package syngodrv

import (
	"errors"
	"testing"

	"github.com/syngodb/syngodrv/wire"
)

// An error of the server carries the number of its code: for a code this driver names, beside
// the error it stands for, and for a code a later server says that this driver has no name
// for, as what tells it from another. Such an error is ErrServer, with the server's words.
func TestAnErrorOfTheServerSaysItsCode(t *testing.T) {
	for _, c := range []struct {
		code uint32
		is   error
	}{
		{wire.CodeForbidden, ErrForbidden},
		{wire.CodeNoDatabase, ErrNoDatabase},
		{wire.CodeUnsupported, ErrUnsupported},
		{wire.CodePassphrase, ErrPassphrase},
		{wire.CodeNotFresh, ErrNotFresh},
		{wire.CodeNoMajority, ErrNoMajority},
		{wire.CodeNotComplete, ErrNotComplete},
		{wire.CodeClocksDisagree, ErrClocksDisagree},
		{wire.CodePositionUnknown, ErrPositionUnknown},
		{wire.CodePositionLost, ErrPositionLost},
		{52, ErrServer},
		{9999, ErrServer},
	} {
		err := errorOf(&wire.Error{Code: c.code, Message: "what the server said"})
		var said *ServerError
		if !errors.As(err, &said) || said.Code != c.code || said.Message != "what the server said" || !errors.Is(err, c.is) {
			t.Errorf("the code %d: %#v", c.code, err)
		}
	}
	// What the public package names stays what it was: its own error, not this type.
	var said *ServerError
	if err := errorOf(&wire.Error{Code: wire.CodeNotFound}); errors.As(err, &said) {
		t.Errorf("an error of the public package came as an error of the server: %#v", err)
	}
}
