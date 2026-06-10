// Copyright 2026 NTT, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package testdb

import (
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"resource-pool-manager/internal/db/model"
	"resource-pool-manager/internal/db/query"
)

type testDBType string

const (
	TestDBTypeDefault                          testDBType = "default"
	TestDBTypeMain                             testDBType = "main"
	TestDBTypeDeployCots                       testDBType = "CotsDeploy"
	TestDBTypeDeployCotsForVM                  testDBType = "CotsForVmDeploy"
	TestDBTypeDeployComposed                   testDBType = "ComposedDeploy"
	TestDBTypeDeployVM                         testDBType = "VMDeploy"
	TestDBTypeDeployComposedFromComposedOrCots testDBType = "ComposedDeployFromComposedOrCots"
	TestDBTypeDeployCotsFromComposedOrCots     testDBType = "CotsDeployFromComposedOrCots"
	TestDBTypeCotsSelection                    testDBType = "CotsSelection"
	TestDBTypeServerFailure                    testDBType = "ServerFailure"
)

type TestDB struct {
	port     int
	userName string
	password string
	dbName   string
	dbConn   *gorm.DB
	postgres *embeddedpostgres.EmbeddedPostgres
	models   []any
	dataPath string
}

type Option struct {
	Port     int
	UserName string
	Password string
	DBName   string
}

var dbMutex sync.Mutex

func NewTestDB(options *Option) (*TestDB, error) {
	return newDatabase(options)
}

func (d *TestDB) Close() {
	dbMutex.Lock()
	defer dbMutex.Unlock()
	sql, err := d.dbConn.DB()
	if err != nil {
		log.Printf("Failed to get db from gorm: %v\n", err)
	} else if sql != nil {
		sql.Close()
	}
	err = d.postgres.Stop()
	if err != nil {
		log.Printf("Failed to stop embedded postgres: %v\n", err)
	}
	err = os.RemoveAll(d.dataPath)
	if err != nil {
		log.Printf("Failed to remove data path %s: %v\n", d.dataPath, err)
	}
}

func (d *TestDB) SetupDB(t testDBType, models ...any) error {
	if len(models) == 0 {
		models = d.models
	}
	if err := d.migrateModels(models...); err != nil {
		return fmt.Errorf("failed to migrate models: %w", err)
	}
	query.Q.ReplaceDB(d.dbConn)
	// setup data according to test db type
	switch t {
	case TestDBTypeDefault:
		// do nothing
	case TestDBTypeMain:
		return d.setupDBDeployMain()
	case TestDBTypeDeployCots:
		return d.setupDBDeployCots()
	case TestDBTypeDeployCotsForVM:
		return d.setupDBDeployCotsForVM()
	case TestDBTypeDeployComposed:
		return d.setupDBDeployComposed()
	case TestDBTypeDeployVM:
		return d.setupDBDeployVM()
	case TestDBTypeDeployComposedFromComposedOrCots:
		return d.setupDBDeployComposedFromComposedOrCots()
	case TestDBTypeDeployCotsFromComposedOrCots:
		return d.setupDBDeployCotsFromComposedOrCots()
	case TestDBTypeCotsSelection:
		return d.setupDBForCotsSelection()
	case TestDBTypeServerFailure:
		return d.setupDBServerFailure()
	default:
		return fmt.Errorf("unknown test db type: %s", t)
	}
	return nil
}

func (d *TestDB) DeleteDB(models ...any) error {
	if len(models) == 0 {
		models = d.models
	}
	if err := d.dropTables(models...); err != nil {
		return fmt.Errorf("failed to drop tables: %w", err)
	}
	return nil
}

func (d *TestDB) GetDB() *gorm.DB {
	return d.dbConn
}

func (d *TestDB) migrateModels(models ...any) error {
	db := d.dbConn
	for idx := range models {
		m := &models[idx]
		err := db.AutoMigrate(*m)
		if err != nil {
			return fmt.Errorf("failed to migrate model: %w", err)
		}
	}
	return nil
}

func (d *TestDB) dropTables(models ...any) error {
	db := d.dbConn
	for idx := range models {
		m := &models[idx]
		err := db.Migrator().DropTable(*m)
		if err != nil {
			return fmt.Errorf("failed to drop table: %w", err)
		}
	}
	return nil
}

func newDatabase(options *Option) (*TestDB, error) {
	const (
		defaultPasswd   = "resource-pool-manager-test"
		defaultUserName = "postgres"
		defaultDBName   = "postgres"
	)

	var (
		passwd   = defaultPasswd
		userName = defaultUserName
		dbName   = defaultDBName
		port     = -1
	)

	if options != nil {
		opt := options
		if opt.Password != "" {
			passwd = opt.Password
		}
		if opt.UserName != "" {
			userName = opt.UserName
		}
		if opt.DBName != "" {
			dbName = opt.DBName
		}
		if opt.Port >= 0 {
			port = opt.Port
		}
	}

	dbMutex.Lock()
	defer dbMutex.Unlock()

	if port < 0 {
		// get free port
		ln, err := net.Listen("tcp", ":0")
		if err != nil {
			return nil, fmt.Errorf("failed to listen at any port: %w", err)
		}
		port = ln.Addr().(*net.TCPAddr).Port
		ln.Close()
	}

	dbDir, err := os.MkdirTemp("/tmp", "db-"+dbName+"-"+strconv.Itoa(port)+"-*")
	if err != nil {
		return nil, err
	}
	dbDataDir, err := os.MkdirTemp(dbDir, "data")
	if err != nil {
		return nil, err
	}

	// start embedded postgres
	config := embeddedpostgres.
		DefaultConfig().
		Port(uint32(port)).
		Password(passwd).
		Username(userName).
		Database(dbName).
		CachePath(dbDir).
		RuntimePath(dbDataDir)
	embPostgres := embeddedpostgres.NewDatabase(config)
	err = embPostgres.Start()
	if err != nil {
		return nil, fmt.Errorf("failed to start embedded postgres: %w", err)
	}

	// create logger for gorm
	newLogger := logger.New(
		log.New(os.Stdout, "\r\n", log.LstdFlags), // io writer
		logger.Config{
			SlowThreshold: time.Second, // Slow SQL threshold
			LogLevel:      logger.Info, // Log level
			Colorful:      false,
		},
	)

	// connect to db
	dsn := fmt.Sprintf("host=localhost port=%d user=%s password=%s dbname=%s sslmode=disable",
		port, userName, passwd, dbName)
	db, err := gorm.Open(
		postgres.Open(dsn),
		&gorm.Config{
			Logger: newLogger,
		},
	)
	if err != nil {
		err = fmt.Errorf("failed to connect to db: %w", err)
		stopErr := embPostgres.Stop()
		if stopErr != nil {
			err = fmt.Errorf("%w: %w", err, stopErr)
		}
		return nil, err
	}

	// create extension for uuid generation
	err = db.Exec(`CREATE EXTENSION IF NOT EXISTS "uuid-ossp";`).Error
	if err != nil {
		err = fmt.Errorf("failed to create extension uuid-ossp: %w", err)
		sql, dbErr := db.DB()
		if dbErr != nil {
			err = fmt.Errorf("%w: %w", err, dbErr)
		} else if sql != nil {
			sql.Close()
		}
		stopErr := embPostgres.Stop()
		if stopErr != nil {
			err = fmt.Errorf("%w: %w", err, stopErr)
		}
		return nil, err
	}

	query.SetDefault(db)

	models := []any{
		&model.TPhysical{},
		&model.TLocation{},
		&model.TCotsServerPool{},
		&model.TCotsServerGpu{},
		&model.TCdi{},
		&model.TCdiComputePool{},
		&model.TCdiBox{},
		&model.TCdiGpu{},
		&model.TCdiSsd{},
		&model.TCdiNic{},
		&model.TMaa{},
		&model.TNwSwitch{},
		&model.TNwPort{},
		&model.TOsInfo{},
		&model.TTenant{},
		&model.TLogicalServer{},
		&model.TVlan{},
	}

	return &TestDB{
		port:     port,
		userName: userName,
		password: passwd,
		dbName:   dbName,
		dbConn:   db,
		postgres: embPostgres,
		models:   models,
		dataPath: dbDir,
	}, nil
}
