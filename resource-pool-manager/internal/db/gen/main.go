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

package main

import (
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"gorm.io/driver/postgres"
	"gorm.io/gen"
	"gorm.io/gorm"
)

const FileMode = 0644

// This tool automatically generates GORM code from an existing PostgreSQL schema.
// You must create the tables in advance using create-tables.sql.
// The generated code will be output to ../query and ../model directories.
// Note: Some generated models contain created_at and updated_at fields.
// If the gorm tag for these fields specifies (now() AT TIME ZONE 'UTC'),
// string parsing will fail internally, and migration will not work correctly.
// So, after generation, replace `(now() AT TIME ZONE 'UTC"` with `(now() AT TIME ZONE 'UTC')"`
func main() {
	var host, user, password, dbname, port string
	flag.StringVar(&host, "host", "127.0.0.1", "host of PostgreSQL.")
	flag.StringVar(&port, "port", "50000", "port of PostgreSQL.")
	flag.StringVar(&user, "user", "postgres", "user of PostgreSQL.")
	flag.StringVar(&dbname, "dbname", "postgres", "dbname of PostgreSQL.")
	flag.StringVar(&password, "password", "resource-pool-manager-gen-code", "password of PostgreSQL.")
	flag.Parse()

	fmt.Printf("target  : %s:%s:\n", host, port)
	fmt.Printf("user    : %s\n", user)
	fmt.Printf("dbname  : %s\n", dbname)
	fmt.Printf("password: %s\n", password)

	dsn := "host=" + host +
		" user=" + user +
		" password=" + password +
		" dbname=" + dbname +
		" port=" + port +
		" sslmode=disable" +
		" TimeZone=Asia/Tokyo"
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		panic(err)
	}

	g := gen.NewGenerator(gen.Config{
		OutPath:           "../query", // output dir
		Mode:              gen.WithDefaultQuery | gen.WithQueryInterface,
		FieldWithIndexTag: true,
		FieldWithTypeTag:  true,
		FieldNullable:     true,
	})

	g.UseDB(db)
	all := g.GenerateAllTable() // database to table model.

	g.ApplyBasic(all...)

	// Generate the code
	g.Execute()

	// Replace in generated files for bugs? in gorm/gen
	err = replaceInFiles("../model", ".gen.go", "(now() AT TIME ZONE 'UTC\"", "(now() AT TIME ZONE 'UTC')\"")
	if err != nil {
		panic(err)
	}
}

// replaceInFiles recursively processes files under the given directory,
// replacing oldStr with newStr in files that have the specified suffix.
func replaceInFiles(rootDir, suffix, oldStr, newStr string) error {
	return filepath.WalkDir(rootDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), suffix) {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		updated := strings.ReplaceAll(string(data), oldStr, newStr)
		if updated != string(data) {
			if err := os.WriteFile(path, []byte(updated), FileMode); err != nil {
				return err
			}
		}
		return nil
	})
}
