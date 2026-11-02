// Local default for DATABASE_URL_TEST: PostgreSQL 16 peer auth over the unix
// socket, no credentials involved. Other environments set DATABASE_URL_TEST to
// their own test database; emptying it makes the DB-backed suites skip
// (it.skipIf in the tests).
process.env.DATABASE_URL_TEST ??= 'postgres:///outrun_test?host=/var/run/postgresql';
