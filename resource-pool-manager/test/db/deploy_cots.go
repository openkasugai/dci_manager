package testdb

import (
	"context"
)

func (d *TestDB) setupDBDeployCots() error {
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

	if err := d.deployCotsServerPoolDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerGpuDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiComputePoolDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiBoxDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiGpuDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiNicDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiSsdDefault(ctx); err != nil {
		return err
	}

	if err := d.deployTenantWithAddressRange(ctx); err != nil {
		return err
	}

	if err := d.deployNwSwitchDefault(ctx); err != nil {
		return err
	}

	if err := d.deployNwPortDefault(ctx); err != nil {
		return err
	}

	if err := d.deployOsInfoDefault(ctx); err != nil {
		return err
	}

	return nil
}

func (d *TestDB) setupDBDeployCotsForVM() error {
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

	if err := d.deployCotsServerPoolDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerGpuDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiComputePoolDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiBoxDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiGpuDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiNicDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiSsdDefault(ctx); err != nil {
		return err
	}

	if err := d.deployTenantDefault(ctx); err != nil {
		return err
	}

	if err := d.deployNwSwitchDefault(ctx); err != nil {
		return err
	}

	if err := d.deployNwPortDefault(ctx); err != nil {
		return err
	}

	if err := d.deployOsInfoDefault(ctx); err != nil {
		return err
	}

	return nil
}

func (d *TestDB) setupDBForCotsSelection() error {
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

	if err := d.deployCotsServerPoolForSelection(ctx); err != nil {
		return err
	}

	if err := d.deployCotsServerGpuDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiComputePoolDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiBoxDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiGpuDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiNicDefault(ctx); err != nil {
		return err
	}

	if err := d.deployCdiSsdDefault(ctx); err != nil {
		return err
	}

	if err := d.deployTenantWithAddressRange(ctx); err != nil {
		return err
	}

	if err := d.deployNwSwitchDefault(ctx); err != nil {
		return err
	}

	if err := d.deployNwPortDefault(ctx); err != nil {
		return err
	}

	if err := d.deployOsInfoDefault(ctx); err != nil {
		return err
	}

	return nil
}
