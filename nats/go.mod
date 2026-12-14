module github.com/luminyra/resil/nats

go 1.27

require (
	github.com/luminyra/resil v0.4.0
	github.com/nats-io/nats.go v1.56.0
)

require (
	github.com/klauspost/compress v1.20.0 // indirect
	github.com/luminyra/conc v0.3.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/nats-io/nkeys v0.4.16 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	golang.org/x/crypto v0.57.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
)

// Until resil v0.5.0 is tagged.
replace github.com/luminyra/resil => ../
