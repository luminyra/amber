module github.com/luminyra/amber/integration

go 1.27

replace github.com/luminyra/amber => ../

require (
	github.com/jackc/pgx/v5 v5.13.0
	github.com/luminyra/amber v0.3.0
	github.com/luminyra/cask v0.8.0
	github.com/luminyra/lore v0.3.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/luminyra/coll v0.1.2 // indirect
	github.com/luminyra/conc v0.4.0 // indirect
	github.com/luminyra/errs v0.2.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/memo v0.7.0 // indirect
	github.com/luminyra/resil v0.6.1 // indirect
	github.com/luminyra/veto v0.3.1 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)
