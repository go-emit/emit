module github.com/go-emit/emit/otel

go 1.26.0

require (
	github.com/go-emit/emit v1.0.0
	go.opentelemetry.io/otel v1.28.0
	go.opentelemetry.io/otel/metric v1.28.0
	go.opentelemetry.io/otel/trace v1.28.0
)

// Use the local core module during development; remove before tagging a release.
replace github.com/go-emit/emit => ../
