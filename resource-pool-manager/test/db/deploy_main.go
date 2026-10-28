package testdb

import (
	"context"
)

func (d *TestDB) setupDBDeployMain() error {
	ctx := context.Background()

	if err := d.deployPhysicalDefault(ctx); err != nil {
		return err
	}

	return nil
}
