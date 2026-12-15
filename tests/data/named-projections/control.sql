CREATE TABLE Errors (host String, hits UInt64, detail Nullable(String), active Bool) ENGINE = Memory;
INSERT INTO Errors (hits, active, host, detail) VALUES (9007199254740993, true, 'alpha', NULL), (9007199254740992, true, 'too low', NULL), (18446744073709551615, false, 'filtered', 'hidden');
INSERT INTO Errors (hits, active, host, detail) VALUES (9007199254740993, true, 'later', 'O''Brien'), (18446744073709551615, true, 'peak', NULL), (22, true, 'small', '✓');
SELECT host AS service, detail FROM Errors WHERE active = true AND hits >= 9007199254740993 ORDER BY hits DESC, host ASC LIMIT 3;
SELECT host FROM Errors WHERE detail IS NULL ORDER BY hits ASC LIMIT 3;
SELECT host FROM Errors WHERE detail IS NOT NULL ORDER BY detail DESC LIMIT 3;
SELECT host FROM Errors WHERE hits = 18446744073709551615 ORDER BY host LIMIT 2;
SELECT host FROM Errors WHERE detail = 'O''Brien' LIMIT 1;
SELECT host FROM Errors WHERE detail != NULL LIMIT 1;
