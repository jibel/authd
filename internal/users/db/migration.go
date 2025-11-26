package db

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ubuntu/authd/internal/users/db/bbolt"
	"github.com/ubuntu/authd/internal/users/localentries"
	"github.com/ubuntu/authd/log"
	"github.com/ubuntu/decorate"
)

// MigrateFromBBoltToSQLite migrates data from bbolt to SQLite.
func MigrateFromBBoltToSQLite(dbDir string) error {
	m, err := New(dbDir)
	if err != nil {
		return err
	}
	defer func() {
		err := m.Close()
		if err != nil {
			log.Warningf(context.Background(), "Failed to close database after migration: %v", err)
		}
	}()

	err = m.migrateFromBBoltToSQLite(dbDir)
	if err != nil {
		return err
	}

	// Apply schema migrations after the migration to SQLite.
	// The call to `New` above created the database with the current schema version,
	// so we need to set the schema version to 0 first.
	if err := setSchemaVersion(m.db, 0); err != nil {
		return fmt.Errorf("failed to reset schema version: %w", err)
	}
	if err := m.maybeApplyMigrations(); err != nil {
		return err
	}

	return nil
}

func (m *Manager) migrateFromBBoltToSQLite(dbDir string) (err error) {
	log.Infof(context.Background(), "Migrating data from bbolt to SQLite")

	// Open the bbolt database.
	bboltDB, err := bbolt.New(dbDir)
	if err != nil {
		return err
	}
	defer func() {
		err := bboltDB.Close()
		if err != nil {
			log.Warningf(context.Background(), "Failed to close bbolt database: %v", err)
		}
	}()

	// Use transaction to ensure that all data is migrated or none at all
	tx, err := m.db.Begin()
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}

	// Ensure the transaction is committed or rolled back
	defer func() {
		err = commitOrRollBackTransaction(err, tx)
	}()

	// Migrate users
	bboltUsers, err := bboltDB.AllUsers()
	if err != nil {
		return err
	}

	for _, u := range bboltUsers {
		brokerID, err := bboltDB.BrokerForUser(u.Name)
		if err != nil {
			return err
		}

		user := UserRow{
			Name:     u.Name,
			UID:      u.UID,
			GID:      u.GID,
			Gecos:    u.Gecos,
			Dir:      u.Dir,
			Shell:    u.Shell,
			BrokerID: brokerID,
		}

		log.Debugf(context.Background(), "Migrating user %v", user.Name)
		if err := insertUser(tx, user); err != nil {
			return err
		}
	}

	// Migrate groups
	bboltGroups, err := bboltDB.AllGroups()
	if err != nil {
		return err
	}

	for _, g := range bboltGroups {
		group := GroupRow{
			Name: g.Name,
			GID:  g.GID,
			UGID: g.UGID,
		}

		log.Debugf(context.Background(), "Migrating group %v", group.Name)
		if err := insertGroup(tx, group); err != nil {
			return err
		}
	}

	// Add users to groups
	for _, u := range bboltUsers {
		groups, err := bboltDB.UserGroups(u.UID)
		if errors.Is(err, bbolt.NoDataFoundError{}) {
			continue
		}
		if err != nil {
			return err
		}

		for _, g := range groups {
			if err := addUserToGroup(tx, u.UID, g.GID); err != nil {
				return err
			}
		}
	}

	// Add user to local groups
	for _, u := range bboltUsers {
		localGroups, err := bboltDB.UserLocalGroups(u.UID)
		if errors.Is(err, bbolt.NoDataFoundError{}) {
			continue
		}
		if err != nil {
			return err
		}

		for _, g := range localGroups {
			if err := addUserToLocalGroup(tx, u.UID, g); err != nil {
				return err
			}
		}
	}

	log.Debug(context.Background(), "Done migrating data from bbolt to SQLite")
	return nil
}

type schemaMigration struct {
	description string
	migrate     func(*Manager) error
}

var schemaMigrations = []schemaMigration{
	{
		description: "Migrate to lowercase user and group names",
		migrate: func(m *Manager) error {
			// Start a transaction to ensure atomicity
			tx, err := m.db.Begin()

			// Ensure the transaction is committed or rolled back
			defer func() {
				err = commitOrRollBackTransaction(err, tx)
			}()

			rows, err := tx.Query(`SELECT name FROM users`)
			if err != nil {
				return fmt.Errorf("failed to get users from database: %w", err)
			}
			defer rows.Close()

			var oldNames, newNames []string
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					return fmt.Errorf("failed to scan user name: %w", err)
				}
				oldNames = append(oldNames, name)
				newNames = append(newNames, strings.ToLower(name))
			}

			if err := renameUsersInGroupFile(oldNames, newNames); err != nil {
				return fmt.Errorf("failed to rename users in %s file: %w",
					localentries.GroupFile, err)
			}

			// Delete groups that would cause unique constraint violations
			if err := removeGroupsWithNameConflicts(tx); err != nil {
				return fmt.Errorf("failed to remove groups with name conflicts: %w", err)
			}

			query := `UPDATE users SET name = LOWER(name);
					  UPDATE groups SET ugid = LOWER(ugid) WHERE ugid = name;
					  UPDATE groups SET name = LOWER(name);`
			_, err = tx.Exec(query)
			return err
		},
	},
	{
		description: "Add column 'locked' to users table",
		migrate: func(m *Manager) error {
			// Start a transaction to ensure atomicity
			tx, err := m.db.Begin()
			if err != nil {
				return fmt.Errorf("failed to start transaction: %w", err)
			}

			// Ensure the transaction is committed or rolled back
			defer func() {
				err = commitOrRollBackTransaction(err, tx)
			}()

			// Check if the 'locked' column already exists
			var exists bool
			err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM pragma_table_info('users') WHERE name = 'locked')").Scan(&exists)
			if err != nil {
				return fmt.Errorf("failed to check if 'locked' column exists: %w", err)
			}
			if exists {
				log.Debug(context.Background(), "'locked' column already exists in users table, skipping migration")
				return nil
			}

			// Add the 'locked' column to the users table
			_, err = tx.Exec("ALTER TABLE users ADD COLUMN locked BOOLEAN DEFAULT FALSE")
			if err != nil {
				return fmt.Errorf("failed to add 'locked' column to users table: %w", err)
			}

			return nil
		},
	},
	{
		description: "Migrate to STRICT tables and fix UGID column type",
		migrate: func(m *Manager) error {
			// Start a transaction to ensure atomicity
			tx, err := m.db.Begin()
			if err != nil {
				return fmt.Errorf("failed to start transaction: %w", err)
			}

			// Ensure the transaction is committed or rolled back
			defer func() {
				err = commitOrRollBackTransaction(err, tx)
			}()

			// SQLite doesn't support ALTER TABLE to add STRICT mode or change column types,
			// so we need to recreate the tables. We'll:
			// 1. Create new STRICT tables with correct types
			// 2. Copy data from old tables
			// 3. Drop old tables
			// 4. Rename new tables

			// Create new users table with STRICT mode
			_, err = tx.Exec(`
				CREATE TABLE users_new (
					name      TEXT NOT NULL,
					uid       INTEGER PRIMARY KEY,
					gid       INTEGER NOT NULL,
					gecos     TEXT DEFAULT '',
					dir       TEXT DEFAULT '',
					shell     TEXT DEFAULT '/bin/bash',
					broker_id TEXT DEFAULT '',
					locked    INTEGER DEFAULT 0
				) STRICT`)
			if err != nil {
				return fmt.Errorf("failed to create new users table: %w", err)
			}

			// Copy data from old users table, converting locked boolean to integer
			_, err = tx.Exec(`
				INSERT INTO users_new (name, uid, gid, gecos, dir, shell, broker_id, locked)
				SELECT name, uid, gid, 
					COALESCE(gecos, ''), 
					COALESCE(dir, ''), 
					COALESCE(shell, '/bin/bash'), 
					COALESCE(broker_id, ''), 
					CASE WHEN locked THEN 1 ELSE 0 END
				FROM users`)
			if err != nil {
				return fmt.Errorf("failed to copy users data: %w", err)
			}

			// Create new groups table with STRICT mode and TEXT ugid
			_, err = tx.Exec(`
				CREATE TABLE groups_new (
					name TEXT NOT NULL,
					gid  INTEGER PRIMARY KEY,
					ugid TEXT NOT NULL
				) STRICT`)
			if err != nil {
				return fmt.Errorf("failed to create new groups table: %w", err)
			}

			// Copy data from old groups table, converting ugid to text
			// Note: The old schema used uppercase 'GROUPS' for the table name
			_, err = tx.Exec(`
				INSERT INTO groups_new (name, gid, ugid)
				SELECT name, gid, CAST(ugid AS TEXT) FROM GROUPS`)
			if err != nil {
				return fmt.Errorf("failed to copy groups data: %w", err)
			}

			// Create new users_to_groups table with STRICT mode
			_, err = tx.Exec(`
				CREATE TABLE users_to_groups_new (
					uid INTEGER NOT NULL,
					gid INTEGER NOT NULL,
					PRIMARY KEY (uid, gid),
					FOREIGN KEY (uid) REFERENCES users_new (uid) ON DELETE CASCADE,
					FOREIGN KEY (gid) REFERENCES groups_new (gid) ON DELETE CASCADE
				) STRICT`)
			if err != nil {
				return fmt.Errorf("failed to create new users_to_groups table: %w", err)
			}

			// Copy data from old users_to_groups table
			_, err = tx.Exec(`
				INSERT INTO users_to_groups_new (uid, gid)
				SELECT uid, gid FROM users_to_groups`)
			if err != nil {
				return fmt.Errorf("failed to copy users_to_groups data: %w", err)
			}

			// Create new users_to_local_groups table with STRICT mode
			_, err = tx.Exec(`
				CREATE TABLE users_to_local_groups_new (
					uid        INTEGER NOT NULL,
					group_name TEXT NOT NULL,
					PRIMARY KEY (uid, group_name),
					FOREIGN KEY (uid) REFERENCES users_new (uid) ON DELETE CASCADE
				) STRICT`)
			if err != nil {
				return fmt.Errorf("failed to create new users_to_local_groups table: %w", err)
			}

			// Copy data from old users_to_local_groups table
			_, err = tx.Exec(`
				INSERT INTO users_to_local_groups_new (uid, group_name)
				SELECT uid, group_name FROM users_to_local_groups`)
			if err != nil {
				return fmt.Errorf("failed to copy users_to_local_groups data: %w", err)
			}

			// Create new schema_version table with STRICT mode
			_, err = tx.Exec(`
				CREATE TABLE schema_version_new (
					version INTEGER PRIMARY KEY
				) STRICT`)
			if err != nil {
				return fmt.Errorf("failed to create new schema_version table: %w", err)
			}

			// Copy data from old schema_version table
			_, err = tx.Exec(`
				INSERT INTO schema_version_new (version)
				SELECT version FROM schema_version`)
			if err != nil {
				return fmt.Errorf("failed to copy schema_version data: %w", err)
			}

			// Drop old indexes
			_, err = tx.Exec(`
				DROP INDEX IF EXISTS idx_user_name;
				DROP INDEX IF EXISTS idx_group_name;
				DROP INDEX IF EXISTS idx_group_ugid`)
			if err != nil {
				return fmt.Errorf("failed to drop old indexes: %w", err)
			}

			// Drop old tables (order matters due to foreign keys)
			// Note: The old schema used uppercase 'GROUPS' for the table name
			_, err = tx.Exec(`
				DROP TABLE users_to_groups;
				DROP TABLE users_to_local_groups;
				DROP TABLE GROUPS;
				DROP TABLE users;
				DROP TABLE schema_version`)
			if err != nil {
				return fmt.Errorf("failed to drop old tables: %w", err)
			}

			// Rename new tables
			_, err = tx.Exec(`
				ALTER TABLE users_new RENAME TO users;
				ALTER TABLE groups_new RENAME TO groups;
				ALTER TABLE users_to_groups_new RENAME TO users_to_groups;
				ALTER TABLE users_to_local_groups_new RENAME TO users_to_local_groups;
				ALTER TABLE schema_version_new RENAME TO schema_version`)
			if err != nil {
				return fmt.Errorf("failed to rename tables: %w", err)
			}

			// Recreate indexes
			_, err = tx.Exec(`
				CREATE UNIQUE INDEX "idx_user_name" ON users ("name");
				CREATE UNIQUE INDEX "idx_group_name" ON groups ("name");
				CREATE UNIQUE INDEX "idx_group_ugid" ON groups ("ugid")`)
			if err != nil {
				return fmt.Errorf("failed to create indexes: %w", err)
			}

			return nil
		},
	},
}

func (m *Manager) maybeApplyMigrations() error {
	currentVersion, err := getSchemaVersion(m.db)
	if err != nil {
		return err
	}

	if currentVersion >= len(schemaMigrations) {
		return nil
	}

	log.Debugf(context.Background(), "Schema version before migrations: %d", currentVersion)

	v := 0
	for _, migration := range schemaMigrations {
		v++
		if currentVersion >= v {
			continue
		}

		log.Infof(context.Background(), "Applying schema migration: %s", migration.description)
		if err := migration.migrate(m); err != nil {
			return fmt.Errorf("error applying schema migration: %w", err)
		}

		if err := setSchemaVersion(m.db, v); err != nil {
			return fmt.Errorf("failed to update schema version: %w", err)
		}
	}

	log.Debugf(context.Background(), "Schema version after migrations: %d", v)

	return nil
}

// renameUsersInGroupFile renames users in the /etc/group file.
func renameUsersInGroupFile(oldNames, newNames []string) (err error) {
	decorate.OnError(&err, "failed to rename users in local groups: %v -> %v",
		oldNames, newNames)

	log.Debugf(context.Background(), "Renaming users in local groups: %v -> %v",
		oldNames, newNames)

	if len(oldNames) == 0 && len(newNames) == 0 {
		// Nothing to do.
		return nil
	}

	entries, entriesUnlock, err := localentries.WithUserDBLock()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, entriesUnlock()) }()

	groups, err := localentries.GetGroupEntries(entries)
	if err != nil {
		return err
	}
	for idx, group := range groups {
		for j, user := range group.Users {
			for k, oldName := range oldNames {
				if user == oldName {
					groups[idx].Users[j] = newNames[k]
				}
			}
		}
	}

	return localentries.SaveGroupEntries(entries, groups)
}

func removeGroupsWithNameConflicts(db queryable) error {
	// Delete groups with conflicting names
	rows, err := db.Query(`
		SELECT name FROM groups
		WHERE rowid NOT IN (
			SELECT MIN(rowid)
			FROM groups
			GROUP BY LOWER(name)
		);`)
	if err != nil {
		return fmt.Errorf("failed to query for groups with name conflicts: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return fmt.Errorf("failed to scan group name: %w", err)
		}

		log.Noticef(context.Background(), "Deleting group due to name conflict: %s", name)
		if _, err := db.Exec("DELETE FROM groups WHERE name = ?", name); err != nil {
			return fmt.Errorf("failed to delete group %s: %w", name, err)
		}
	}

	return nil
}
