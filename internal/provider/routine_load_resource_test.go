package provider

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/gr8-toolkit/terraform-provider-starrocks/internal/client"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
)

func TestRoutineLoadPatch(t *testing.T) {
	next := client.RoutineLoadDef{
		Database: "db", Name: "load", SourceType: "KAFKA",
		Properties: map[string]string{"task_consume_second": "12", "task_timeout_second": "60", "format": "csv"},
		SourceProperties: map[string]string{
			"kafka_topic": "events", "kafka_broker_list": "b:9092", "kafka_partitions": "0,1", "kafka_offsets": "0,OFFSET_END",
		},
	}
	old := client.RoutineLoadDef{
		Properties: map[string]string{"task_consume_second": "10", "task_timeout_second": "60", "format": "csv"},
		SourceProperties: map[string]string{
			"kafka_topic": "events", "kafka_broker_list": "b:9092", "kafka_partitions": "0,1", "kafka_offsets": "0,0",
		},
	}
	patch, changed := routineLoadPatch(next, old)
	if !changed || len(patch.Properties) != 2 || patch.Properties["task_timeout_second"] != "60" ||
		len(patch.SourceProperties) != 2 || patch.SourceProperties["kafka_partitions"] != "0,1" {
		t.Fatalf("invalid Routine Load patch: %+v", patch)
	}
}

func TestAcc_RoutineLoad_kafka(t *testing.T) {
	skipIfNotAcc(t)
	broker, topic := os.Getenv("STARROCKS_KAFKA_BROKERS"), os.Getenv("STARROCKS_KAFKA_TOPIC")
	if broker == "" || topic == "" {
		t.Skip("set STARROCKS_KAFKA_BROKERS and STARROCKS_KAFKA_TOPIC to run this test")
	}
	const name, address = "acc_kafka_routine_load", "starrocks_routine_load.test"
	initial := accKafkaRoutineLoadConfig(name, broker, topic, 3, false, "OFFSET_BEGINNING")
	updated := accKafkaRoutineLoadConfig(name, broker, topic, 6, false, "OFFSET_END")
	paused := accKafkaRoutineLoadConfig(name, broker, topic, 6, true, "OFFSET_END")
	var id string
	sameJob := func(s *terraform.State) error {
		got := s.RootModule().Resources[address].Primary.Attributes["job_id"]
		if got == "" {
			return fmt.Errorf("no job_id for %s", address)
		}
		if id == "" {
			id = got
		} else if got != id {
			return fmt.Errorf("job was replaced: %s -> %s", id, got)
		}
		return nil
	}
	updatePlan := resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
		plancheck.ExpectResourceAction(address, plancheck.ResourceActionUpdate),
	}}
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accRoutineLoadDestroyed(name),
		Steps: []resource.TestStep{
			{Config: initial, Check: sameJob},
			{
				Config: updated, ConfigPlanChecks: updatePlan,
				Check: resource.ComposeAggregateTestCheckFunc(
					sameJob,
					resource.TestCheckResourceAttr(address, "paused", "false"),
					resource.TestCheckResourceAttr(address, "properties.max_error_number", "6"),
					resource.TestCheckResourceAttr(address, "properties.max_filter_ratio", "0.5"),
					resource.TestCheckResourceAttr(address, "where", "id >= 6"),
					resource.TestCheckResourceAttr(address, "source_properties.kafka_offsets", "OFFSET_END"),
				),
			},
			{
				Config: paused, ConfigPlanChecks: updatePlan,
				Check: resource.ComposeAggregateTestCheckFunc(sameJob, resource.TestCheckResourceAttr(address, "status", "PAUSED")),
			},
			{
				ResourceName:                         address,
				ImportState:                          true,
				ImportStateId:                        accDB + "." + name,
				ImportStateVerify:                    true,
				ImportStateVerifyIdentifierAttribute: "job_id",
				ImportStateVerifyIgnore:              []string{"properties", "source_properties", "columns", "where"},
			},
			{
				Config: paused,
				Check: func(_ *terraform.State) error {
					c, err := accClient()
					if err != nil {
						return err
					}
					defer c.DB.Close()
					where := "id >= 90"
					return c.AlterRoutineLoad(context.Background(), client.RoutineLoadDef{
						Database: accDB, Name: name, SourceType: "KAFKA", Where: &where,
						Properties: map[string]string{"max_error_number": "90"},
					})
				},
				ExpectNonEmptyPlan: true,
			},
			{Config: paused, ConfigPlanChecks: updatePlan, Check: sameJob},
			{
				Config:   accKafkaRoutineLoadConfig(name, broker, topic+"-replacement", 6, true, "OFFSET_END"),
				PlanOnly: true, ExpectNonEmptyPlan: true,
				ConfigPlanChecks: resource.ConfigPlanChecks{PostApplyPreRefresh: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(address, plancheck.ResourceActionDestroyBeforeCreate),
				}},
			},
		},
	})
}

func accRoutineLoadDestroyed(name string) resource.TestCheckFunc {
	return func(_ *terraform.State) error {
		c, err := accClient()
		if err != nil {
			return err
		}
		defer c.DB.Close()
		job, err := c.GetRoutineLoad(context.Background(), accDB, name)
		if err != nil {
			return err
		}
		if job != nil {
			return fmt.Errorf("Routine Load job %s.%s is still active", accDB, name)
		}
		return nil
	}
}

func accKafkaRoutineLoadConfig(name, broker, topic string, maxErrors int, paused bool, offset string) string {
	return accProviderBlock() + accIndexTableConfig(name+"_table") + fmt.Sprintf(`
resource "starrocks_routine_load" "test" {
  database         = starrocks_table.base.database
  table            = starrocks_table.base.name
  name             = %q
  source_type      = "KAFKA"
  paused           = %t
  column_separator = "|"
  row_delimiter    = "\n"
  columns          = "id, payload"
  where            = "id >= %d"
  properties = {
    format              = "csv"
    max_error_number    = "%d"
    max_filter_ratio    = "0.5"
    task_consume_second = "5"
    task_timeout_second = "40"
    enclose             = "\""
  }
  source_properties = {
    kafka_broker_list = %q
    kafka_topic       = %q
    kafka_partitions  = "0"
    kafka_offsets     = %q
    "property.group.id" = "tf_acc_routine_load"
  }
}
`, name, paused, maxErrors, maxErrors, broker, topic, offset)
}

func TestAcc_RoutineLoad_pulsar(t *testing.T) {
	skipIfNotAcc(t)
	serviceURL, topic := os.Getenv("STARROCKS_PULSAR_SERVICE_URL"), os.Getenv("STARROCKS_PULSAR_TOPIC")
	if serviceURL == "" || topic == "" {
		t.Skip("set STARROCKS_PULSAR_SERVICE_URL and STARROCKS_PULSAR_TOPIC (a partitioned topic) to run this test")
	}
	const name, address = "acc_pulsar_routine_load", "starrocks_routine_load.test"
	config := func(maxErrors int, position string) string {
		return accProviderBlock() + accIndexTableConfig(name+"_table") + fmt.Sprintf(`
resource "starrocks_routine_load" "test" {
  database    = starrocks_table.base.database
  table       = starrocks_table.base.name
  name        = %q
  source_type = "PULSAR"
  paused      = true
  columns     = "id, payload"
  properties = {
    max_error_number = "%d"
  }
  source_properties = {
    pulsar_service_url       = %q
    pulsar_topic             = %q
    pulsar_subscription      = "tf_acc_routine_load"
    pulsar_partitions        = %q
    pulsar_initial_positions = %q
  }
}
`, name, maxErrors, serviceURL, topic, topic+"-partition-0", position)
	}
	var id string
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accRoutineLoadDestroyed(name),
		Steps: []resource.TestStep{
			{
				Config: config(5, "POSITION_EARLIEST"),
				Check: func(s *terraform.State) error {
					id = s.RootModule().Resources[address].Primary.Attributes["job_id"]
					return nil
				},
			},
			{
				Config: config(8, "POSITION_LATEST"),
				ConfigPlanChecks: resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(address, plancheck.ResourceActionUpdate),
				}},
				Check: resource.ComposeAggregateTestCheckFunc(
					func(s *terraform.State) error {
						if got := s.RootModule().Resources[address].Primary.Attributes["job_id"]; got == "" || got != id {
							return fmt.Errorf("Pulsar job was replaced: %q -> %q", id, got)
						}
						return nil
					},
					resource.TestCheckResourceAttr(address, "status", "PAUSED"),
					resource.TestCheckResourceAttr(address, "properties.max_error_number", "8"),
					resource.TestCheckResourceAttr(address, "source_properties.pulsar_initial_positions", "POSITION_LATEST"),
				),
			},
		},
	})
}
