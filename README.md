# vihi-booking-service

ConnectRPC service for the ViHi booking flow: service catalog browsing, carts, availability, and booking holds.

## Responsibilities

- serve the service catalog (`ListServiceCategories`, `ListServicesInCategory`, `ListCatalogItems`)
- manage carts and booking holds through the booking lifecycle
- expose availability queries for provider schedules
- internal booking APIs used by other ViHi services
- account-deletion worker that removes a deleted provider's service packages from the catalog

## Stack

- Go, ConnectRPC (protobuf contracts from `vihi-proto-registry`)
- PostgreSQL with migrations
- Deployed as part of the ViHi platform composition (see `vihi-platform`)

## Local Run

1. Copy env and fill secrets: `cp env.example .env`
2. Run migrations: `make migrate-up`
3. Start service: `make run`