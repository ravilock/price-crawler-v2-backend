.PHONY: generate-mocks

generate-mocks:
	@set -e; generate() { go run github.com/vektra/mockery/v2@v2.53.2 --dir "$$1" --name "$$2" --inpackage --with-expecter --exported --case underscore; }; \
	generate internal/catalog/handlers '^(OperatorCollections|OperatorProducts|PublicCatalog)$$'; \
	generate internal/catalog/services '^(OperatorRepository|PublicRepository|collectionRepository|publicationRepository|sourceRepository)$$'; \
	generate internal/monitoring/handlers '^monitoringService$$'; \
	generate internal/monitoring/services '^repository$$'; \
	generate internal/profile/services '^Store$$'
