package provider

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
)

const accMaterializedViewAddress = "starrocks_materialized_view.test"

func TestAcc_MaterializedView_lifecycle(t *testing.T) {
	skipIfNotAcc(t)
	const name = "acc_mv_event_counts"
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accCheckMaterializedViewDestroyed(name),
		Steps: []resource.TestStep{
			{
				Config: accMaterializedViewConfig(name, "original"),
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "database", accDB),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "name", name),
					resource.TestMatchResourceAttr(accMaterializedViewAddress, "create_statement", regexp.MustCompile("REFRESH DEFERRED MANUAL")),
				),
			},
			{
				ResourceName:                         accMaterializedViewAddress,
				ImportState:                          true,
				ImportStateId:                        accDB + "." + name,
				ImportStateVerify:                    true,
				ImportStateVerifyIdentifierAttribute: "name",
				ImportStateVerifyIgnore:              []string{"definition"}, // import uses the server-rendered SQL
				ImportStateCheck: func(states []*terraform.InstanceState) error {
					if len(states) != 1 {
						return fmt.Errorf("expected one imported state, got %d", len(states))
					}
					body, ok := strings.CutPrefix(states[0].Attributes["create_statement"], "CREATE MATERIALIZED VIEW `"+name+"`")
					if !ok || states[0].Attributes["definition"] != strings.TrimSpace(body) {
						return fmt.Errorf("import did not populate the materialized view definition")
					}
					return nil
				},
			},
			{
				Config: accMaterializedViewConfig(name, "replacement"),
				ConfigPlanChecks: resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(accMaterializedViewAddress, plancheck.ResourceActionDestroyBeforeCreate),
				}},
				Check: resource.TestMatchResourceAttr(accMaterializedViewAddress, "create_statement", regexp.MustCompile("replacement")),
			},
		},
	})
}

func TestAcc_MaterializedView_drift(t *testing.T) {
	skipIfNotAcc(t)
	const name = "acc_mv_drift"
	config := accMaterializedViewConfig(name, "managed")
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accCheckMaterializedViewDestroyed(name),
		Steps: []resource.TestStep{
			{
				Config: config,
				Check: func(_ *terraform.State) error {
					c, err := accClient()
					if err != nil {
						return err
					}
					defer c.DB.Close()
					_, err = c.DB.Exec(fmt.Sprintf(
						"ALTER MATERIALIZED VIEW `%s`.`%s` SET (\"mv_rewrite_staleness_second\" = \"42\")", accDB, name))
					return err
				},
				ExpectNonEmptyPlan: true,
			},
			{
				Config: config,
				ConfigPlanChecks: resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(accMaterializedViewAddress, plancheck.ResourceActionDestroyBeforeCreate),
				}},
				Check: func(_ *terraform.State) error {
					c, err := accClient()
					if err != nil {
						return err
					}
					defer c.DB.Close()
					return c.DropMaterializedView(context.Background(), accDB, name)
				},
				ExpectNonEmptyPlan: true,
			},
			{
				Config: config,
				ConfigPlanChecks: resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(accMaterializedViewAddress, plancheck.ResourceActionCreate),
				}},
			},
		},
	})
}

func accMaterializedViewConfig(name, comment string) string {
	return accProviderBlock() + accIndexTableConfig(name+"_base") + fmt.Sprintf(`
resource "starrocks_materialized_view" "test" {
  database = starrocks_table.base.database
  name     = %q

  definition = <<-SQL
    COMMENT '%s'
    DISTRIBUTED BY HASH(id) BUCKETS 1
    REFRESH DEFERRED MANUAL
    PROPERTIES ("replication_num" = "1")
    AS SELECT id, COUNT(*) AS n
    FROM ${starrocks_table.base.database}.${starrocks_table.base.name}
    GROUP BY id
  SQL
}
`, name, comment)
}

func accCheckMaterializedViewDestroyed(name string) resource.TestCheckFunc {
	return func(_ *terraform.State) error {
		c, err := accClient()
		if err != nil {
			return err
		}
		defer c.DB.Close()

		mv, err := c.GetMaterializedView(context.Background(), accDB, name)
		if err != nil {
			return err
		}
		if mv != nil {
			return fmt.Errorf("materialized view %s.%s still exists", accDB, name)
		}
		return nil
	}
}

func TestAcc_MaterializedView_alterSettings(t *testing.T) {
	skipIfNotAcc(t)
	const name = "acc_mv_settings"
	var originalID string
	unchangedID := func(_ *terraform.State) error {
		c, err := accClient()
		if err != nil {
			return err
		}
		defer c.DB.Close()
		var id string
		if err := c.DB.QueryRow(`
SELECT MATERIALIZED_VIEW_ID FROM information_schema.materialized_views
WHERE TABLE_SCHEMA = 'tf_acc_test' AND TABLE_NAME = 'acc_mv_settings'`).Scan(&id); err != nil {
			return err
		}
		if originalID == "" {
			originalID = id
		} else if id != originalID {
			return fmt.Errorf("materialized view was replaced: %s -> %s", originalID, id)
		}
		return nil
	}
	initial := accPartitionedMaterializedViewConfig(name, 1, 2, 9, 2, "7 DAY", 14)
	updated := accPartitionedMaterializedViewConfig(name, 1, 4, 10, 3, "10 DAY", 21)
	updatePlan := resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
		plancheck.ExpectResourceAction(accMaterializedViewAddress, plancheck.ResourceActionUpdate),
	}}
	resource.Test(t, resource.TestCase{
		PreCheck: func() {
			accPreCheck(t)
			c, err := accClient()
			if err != nil {
				t.Fatal(err)
			}
			defer c.DB.Close()
			var version string
			if err := c.DB.QueryRow("SELECT current_version()").Scan(&version); err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(version, "4.1.") {
				t.Skipf("tests 4.1 refresh scheduling and partition settings; got %s", version)
			}
		},
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accCheckMaterializedViewDestroyed(name),
		Steps: []resource.TestStep{
			{Config: initial, Check: unchangedID},
			{
				Config: updated, ConfigPlanChecks: updatePlan,
				Check: resource.ComposeAggregateTestCheckFunc(
					unchangedID,
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "refresh_schedule", "SCHEDULE EVERY (INTERVAL 3 DAY)"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "replication_num", "1"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "partition_refresh_number", "4"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "partition_refresh_strategy", "strict"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "auto_refresh_partitions_limit", "10"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "partition_ttl_number", "10"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "partition_ttl", "10 DAY"),
					resource.TestCheckResourceAttr(accMaterializedViewAddress, "partition_retention_condition", "day >= current_date() - INTERVAL 21 DAY"),
				),
			},
			{
				ResourceName:                         accMaterializedViewAddress,
				ImportState:                          true,
				ImportStateId:                        accDB + "." + name,
				ImportStateVerify:                    true,
				ImportStateVerifyIdentifierAttribute: "name",
				ImportStateVerifyIgnore:              []string{"definition"},
			},
			{
				Config: updated,
				Check: func(_ *terraform.State) error {
					c, err := accClient()
					if err != nil {
						return err
					}
					defer c.DB.Close()
					return c.AlterMaterializedView(context.Background(), accDB, name, "SCHEDULE EVERY (INTERVAL 2 DAY)",
						map[string]string{"partition_ttl": "15 DAY"})
				},
				ExpectNonEmptyPlan: true,
			},
			{Config: updated, ConfigPlanChecks: updatePlan, Check: unchangedID},
			{
				Config:             accPartitionedMaterializedViewConfig(name, 2, 4, 10, 3, "10 DAY", 21),
				PlanOnly:           true, // local single-BE deployment can only provision one replica
				ExpectNonEmptyPlan: true,
				ConfigPlanChecks: resource.ConfigPlanChecks{PostApplyPreRefresh: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(accMaterializedViewAddress, plancheck.ResourceActionDestroyBeforeCreate),
				}},
			},
		},
	})
}

func accPartitionedMaterializedViewConfig(name string, replicas, batch, partitions, interval int, ttl string, retentionDays int) string {
	return accProviderBlock() + fmt.Sprintf(`
resource "starrocks_table" "base" {
  database = %q
  name     = %q

  key_type    = "DUPLICATE KEY"
  key_columns = ["day", "id"]
  columns = [
    { name = "day", type = "DATE", nullable = false },
    { name = "id", type = "BIGINT", nullable = false },
  ]
  partition_by   = "PARTITION BY date_trunc('day', day)"
  distributed_by = "DISTRIBUTED BY HASH(id) BUCKETS 1"
  properties     = { replication_num = "1" }
}

resource "starrocks_materialized_view" "test" {
  database = starrocks_table.base.database
  name     = %q

  refresh_schedule              = "SCHEDULE EVERY (INTERVAL %d DAY)"
  replication_num               = %d
  partition_refresh_strategy    = "strict"
  partition_refresh_number      = %d
  auto_refresh_partitions_limit = %d
  partition_ttl_number          = %d
  partition_ttl                 = %q
  partition_retention_condition = "day >= current_date() - INTERVAL %d DAY"

  definition = <<-SQL
    PARTITION BY day
    DISTRIBUTED BY HASH(id) BUCKETS 1
    REFRESH DEFERRED MANUAL
    AS SELECT day, id, COUNT(*) AS n
    FROM ${starrocks_table.base.database}.${starrocks_table.base.name}
    GROUP BY day, id
  SQL
}
`, accDB, name+"_base", name, interval, replicas, batch, partitions, partitions, ttl, retentionDays)
}
