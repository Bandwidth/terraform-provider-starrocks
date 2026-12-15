package provider

import (
	"context"
	"fmt"
	"regexp"
	"testing"

	"github.com/gr8-toolkit/terraform-provider-starrocks/internal/client"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
)

func TestAcc_View_lifecycle(t *testing.T) {
	skipIfNotAcc(t)
	const name, address = "acc_logical_view", "starrocks_view.test"
	start := accViewConfig(name, "original", "INVOKER", 1, true)
	updated := accViewConfig(name, "updated", "NONE", 2, true)
	updatePlan := resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
		plancheck.ExpectResourceAction(address, plancheck.ResourceActionUpdate),
	}}
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accCheckViewDestroyed(name),
		Steps: []resource.TestStep{
			{
				Config: start,
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr(address, "comment", "original"),
					resource.TestCheckResourceAttr(address, "security", "INVOKER"),
					resource.TestCheckResourceAttr(address, "columns.0.name", "event_id"),
					resource.TestCheckResourceAttr(address, "columns.0.comment", `The "ID".`),
				),
			},
			{
				Config: updated, ConfigPlanChecks: updatePlan,
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr(address, "comment", "updated"),
					resource.TestCheckResourceAttr(address, "security", "NONE"),
					resource.TestMatchResourceAttr(address, "create_statement", regexp.MustCompile("id >= 2")),
				),
			},
			{
				ResourceName:                         address,
				ImportState:                          true,
				ImportStateId:                        accDB + "." + name,
				ImportStateVerify:                    true,
				ImportStateVerifyIdentifierAttribute: "name",
				ImportStateVerifyIgnore:              []string{"query"}, // imported query has trimmed whitespace and no terminator
			},
			{
				Config: updated,
				Check: func(_ *terraform.State) error {
					c, err := accClient()
					if err != nil {
						return err
					}
					defer c.DB.Close()
					return c.UpdateView(context.Background(), accDB, name, client.ViewDef{
						Query:   fmt.Sprintf("SELECT id FROM %s.%s WHERE id >= 42", accDB, name+"_base"),
						Comment: "out of band", Security: "INVOKER",
						Columns: []client.ViewColumn{{Name: "event_id", Comment: `The "ID".`}},
					}, true, true)
				},
				ExpectNonEmptyPlan: true,
			},
			{
				Config: updated, ConfigPlanChecks: updatePlan,
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr(address, "comment", "updated"),
					resource.TestCheckResourceAttr(address, "security", "NONE"),
					resource.TestMatchResourceAttr(address, "create_statement", regexp.MustCompile("id >= 2")),
				),
			},
			{
				Config: accViewConfig(name, "", "NONE", 3, false), ConfigPlanChecks: updatePlan,
				Check: resource.ComposeAggregateTestCheckFunc(
					resource.TestCheckResourceAttr(address, "comment", ""),
					resource.TestCheckResourceAttr(address, "output_columns.#", "1"),
					resource.TestCheckResourceAttr(address, "output_columns.0.name", "id"),
				),
			},
		},
	})
}

func TestAcc_View_disappears(t *testing.T) {
	skipIfNotAcc(t)
	const name, address = "acc_logical_view_disappears", "starrocks_view.test"
	config := accViewConfig(name, "disappears", "NONE", 1, false)
	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { accPreCheck(t) },
		ProtoV6ProviderFactories: providerFactories,
		CheckDestroy:             accCheckViewDestroyed(name),
		Steps: []resource.TestStep{
			{
				Config: config,
				Check: func(_ *terraform.State) error {
					c, err := accClient()
					if err != nil {
						return err
					}
					defer c.DB.Close()
					return c.DropView(context.Background(), accDB, name)
				},
				ExpectNonEmptyPlan: true,
			},
			{
				Config: config,
				ConfigPlanChecks: resource.ConfigPlanChecks{PreApply: []plancheck.PlanCheck{
					plancheck.ExpectResourceAction(address, plancheck.ResourceActionCreate),
				}},
			},
		},
	})
}

func accViewConfig(name, comment, security string, minID int, aliases bool) string {
	columns := ""
	if aliases {
		columns = `columns = [{ name = "event_id", comment = "The \"ID\"." }]`
	}
	return accProviderBlock() + accIndexTableConfig(name+"_base") + fmt.Sprintf(`
resource "starrocks_view" "test" {
  database = starrocks_table.base.database
  name     = %q
  comment  = %q
  security = %q

  %s
  query = <<-SQL
    SELECT id FROM ${starrocks_table.base.database}.${starrocks_table.base.name}
    WHERE id >= %d;
  SQL
}
`, name, comment, security, columns, minID)
}

func accCheckViewDestroyed(name string) resource.TestCheckFunc {
	return func(_ *terraform.State) error {
		c, err := accClient()
		if err != nil {
			return err
		}
		defer c.DB.Close()
		view, err := c.GetView(context.Background(), accDB, name)
		if err == nil && view != nil {
			err = fmt.Errorf("view %s.%s still exists", accDB, name)
		}
		return err
	}
}
