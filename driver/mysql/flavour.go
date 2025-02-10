package mysql

// flavour is the server a store runs against. One module, one MAPPING.md and
// one descriptor serve both: only statement texts that differ between the
// two are per flavour, and the published support levels are the same.
type flavour uint8

// The flavours.
const (
	// flavourMySQL is Oracle's MySQL 8.4 and 9.
	flavourMySQL flavour = iota + 1
	// flavourMariaDB is MariaDB 11.4 and 11.6.
	flavourMariaDB
)

// String names the flavour as Config.Flavour writes it.
func (f flavour) String() string {
	switch f {
	case flavourMySQL:
		return FlavourMySQL
	case flavourMariaDB:
		return FlavourMariaDB
	default:
		return "unknown"
	}
}
