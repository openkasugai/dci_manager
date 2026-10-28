package testdb

import (
	"context"
)

func (d *TestDB) setupDBServerFailure() error {
	ctx := context.Background()

	if err := d.deployPhysicalDefault(ctx); err != nil {
		return err
	}

	if err := d.deployLocationDefault(ctx); err != nil {
		return err
	}

	if err := d.deployMaasDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerPoolFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerGpuFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiComputePoolFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiBoxFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiGpuFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiNicFailure(ctx); err != nil {
		return err
	}

	if err := d.deployCdiSsdFailure(ctx); err != nil {
		return err
	}

	if err := d.deployTenantWithAddressRange(ctx); err != nil {
		return err
	}

	if err := d.deployNwSwitchFailure(ctx); err != nil {
		return err
	}

	if err := d.deployNwPortFailure(ctx); err != nil {
		return err
	}

	if err := d.deployOsInfoDefault(ctx); err != nil {
		return err
	}

	return nil
}
