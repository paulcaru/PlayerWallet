# Build a Player Wallet Microservice (.NET 10)

##Context

You are joining a team that builds performance-critical financial microservices for a player account
management (PAM) platform, think of it as a bank for online gaming operators. Our services handle
~20,000 reads/s and ~15,000 writes/s with sub-100ms response times.

##The Task

Build a Player Wallet microservice using .NET Aspire, Microsoft Orleans, Kafka (Confluent.Kafka), and Postgress as persistence
layer. The service must support:
1. Add Funds: Accept an amount and credit the player’s balance.
2. Deduct Funds: Accept an amount and debit it if sufficient funds exist; return an error otherwise.
3. Check Balance: Return the current balance for a player.

###Requirements:
- Model the Player Wallet as an Orleans grain (one grain per player).
- Expose all operations via HTTP API endpoints.
- Persist grain state to a database.
- Publish wallet events (funds added, funds deducted, deduction rejected) to a Kafka topic.
- Include automated tests to:
	- Prove the code works functionally through component tests.
	- Conduct a code performance benchmark for each endpoint. For a 5-minute duration,
	apply a sustained load of 1,000 requests per second and report the resulting mean,
	p(95), p(99), and standard deviation for response times.

- Include Diagrams in Mermaid Syntax
- include fluent validation
- include Comments
- include cancellation tokens
- include correloration
- include swagger
- include clean architecture and CQRS

For every architecture decision:

- compare 3 industry-standard approaches
- explain tradeoffs
- pick one and justify it

decisions.md format:

Decision: what you decided
Options considered: 3 approaches with tradeoffs
Rationale: why this one

###Constraints:

- Keep implementation achievable in 4-6 hours
- Avoid Overengineering
- Document shortcuts explicitly

###Out of Scope:
- authentication and authorization
- multi tenant
- multi currency