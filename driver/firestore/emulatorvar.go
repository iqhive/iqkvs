package firestore

import (
	"os"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// emulatorHostVariable is the variable the client library's high-level
// client reads to find an emulator. Neither this driver nor the generated
// client it uses connects to the address it holds.
const emulatorHostVariable = "FIRESTORE_EMULATOR_HOST"

// refuseEmulatorVariable refuses to open a store when FIRESTORE_EMULATOR_HOST
// is set and Config.Emulator is empty, before any request.
//
// A program that exports the variable believes it is talking to an emulator,
// and without this refusal a store the driver dials would reach production
// with the environment's credentials. The variable is read only to refuse,
// never to configure, which is the one named exception to section 2's rule
// that a constructor reads no environment variable (the Firestore driver decision 10). The
// refusal names the variable and never what it holds.
//
// It covers a client lent in Config.Client and a connection lent with
// option.WithGRPCConn too, as the maintainer's decision reads, although those
// go wherever their lender dialled them; Emulator cannot be set beside either,
// so the refusal says that the one way to open such a store is to unset the
// variable, and does not claim the store would reach production.
func refuseEmulatorVariable(cfg Config) error {
	if cfg.Emulator != "" || os.Getenv(emulatorHostVariable) == "" {
		return nil
	}
	var err error
	switch {
	case cfg.Client != nil || lendsConnection(cfg.ClientOptions):
		err = invalid("%s is set and Emulator is empty; this driver never connects to the address that variable holds, "+
			"and a lent client or connection goes wherever its lender dialled it, beside which Emulator cannot be set: "+
			"unset the variable to open a store over it", emulatorHostVariable)
	default:
		err = invalid("%s is set and Emulator is empty; this driver never connects to the address that variable holds, "+
			"so the store would reach Firestore itself with the environment's credentials: set Emulator to reach an emulator, "+
			"or unset the variable to reach Firestore", emulatorHostVariable)
	}
	return driverutil.Wrap(iqkvs.OpOpen, driverName, err,
		driverutil.Classification{Kind: iqkvs.KindInvalid, Retry: iqkvs.RetryNever})
}
