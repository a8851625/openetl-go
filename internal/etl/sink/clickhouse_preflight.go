package sink

import (
	"context"
	"fmt"
	"regexp"
	"strings"
)

type clickHousePreflightUnknownError struct{ message string }

func (e clickHousePreflightUnknownError) Error() string             { return e.message }
func (e clickHousePreflightUnknownError) PreflightUnverified() bool { return true }

// ClickHouse 24.3 has no CHECK GRANT statement. SHOW GRANTS for the current
// user and enabled roles is readable without granting SELECT on system.grants.
// Keep each entity separate: effective privileges are the union of its grants
// after its own partial revokes, not a global revoke of another role's grant.
func (s *ClickHouseSink) preflightGrants(ctx context.Context) ([][]string, error) {
	roles, err := s.queryContext(ctx, "SELECT arrayJoin(enabledRoles())")
	if err != nil {
		return nil, clickHousePreflightUnknownError{fmt.Sprintf("cannot inspect enabled roles: %v", err)}
	}
	queries := []string{"SHOW GRANTS"}
	for roles.Next() {
		var role string
		if err := roles.Scan(&role); err != nil {
			roles.Close()
			return nil, clickHousePreflightUnknownError{err.Error()}
		}
		queries = append(queries, "SHOW GRANTS FOR "+quoteIdent(role))
	}
	err = roles.Err()
	roles.Close()
	if err != nil {
		return nil, clickHousePreflightUnknownError{err.Error()}
	}
	var entities [][]string
	for _, query := range queries {
		rows, err := s.queryContext(ctx, query)
		if err != nil {
			return nil, clickHousePreflightUnknownError{fmt.Sprintf("cannot inspect effective grants: %v", err)}
		}
		var statements []string
		for rows.Next() {
			var statement string
			if err := rows.Scan(&statement); err != nil {
				rows.Close()
				return nil, clickHousePreflightUnknownError{err.Error()}
			}
			statements = append(statements, statement)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, clickHousePreflightUnknownError{err.Error()}
		}
		entities = append(entities, statements)
	}
	return entities, nil
}

var clickHousePreflightGrantPattern = regexp.MustCompile(`^(GRANT|REVOKE) (.+) ON (.+) (?:TO|FROM) .+$`)
var clickHousePreflightScopePattern = regexp.MustCompile("^(\\*|`(?:``|[^`])*`|[A-Za-z0-9_]+)(?:\\.(\\*|`(?:``|[^`])*`|[A-Za-z0-9_]+))?$")

func clickHousePreflightGrantAllowed(entities [][]string, privilege, database, table string) (bool, bool) {
	unknown := false
	for _, statements := range entities {
		allowed, revoked, entityUnknown := false, false, false
		for _, statement := range statements {
			match := clickHousePreflightGrantPattern.FindStringSubmatch(statement)
			if match == nil {
				if strings.Contains(statement, " ON ") {
					entityUnknown = true
				}
				continue // role assignment; enabled roles were queried independently
			}
			relevant, columnScoped := false, false
			for _, access := range strings.Split(match[2], ",") {
				access = strings.TrimSpace(access)
				if access == "ALL" || access == privilege || privilege == "CREATE TABLE" && access == "CREATE" {
					relevant = true
				}
				if strings.HasPrefix(access, privilege+"(") {
					relevant, columnScoped = true, true
				}
			}
			if !relevant {
				continue
			}
			scope := clickHousePreflightScopePattern.FindStringSubmatch(match[3])
			if scope == nil {
				entityUnknown = true
				continue
			}
			dbScope, tableScope := scope[1], scope[2]
			if tableScope == "" {
				tableScope = "*"
			}
			if dbScope != "*" && strings.ReplaceAll(normalizeClickHouseEngineIdentifier(dbScope), "``", "`") != database {
				continue
			}
			if tableScope != "*" && strings.ReplaceAll(normalizeClickHouseEngineIdentifier(tableScope), "``", "`") != table {
				continue
			}
			if columnScoped {
				entityUnknown = true
				continue
			}
			if match[1] == "REVOKE" {
				revoked = true
			} else {
				allowed = true
			}
		}
		if allowed && !revoked && !entityUnknown {
			return true, true
		}
		unknown = unknown || entityUnknown
	}
	return false, !unknown
}
