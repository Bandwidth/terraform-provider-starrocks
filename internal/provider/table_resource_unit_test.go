package provider

import (
	"strings"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

func TestValidateTableUpdate(t *testing.T) {
	state := tableResourceModel{
		Database:   types.StringValue("db"),
		Name:       types.StringValue("events"),
		Engine:     types.StringValue("OLAP"),
		KeyType:    types.StringValue("DUPLICATE KEY"),
		KeyColumns: types.ListValueMust(types.StringType, []attr.Value{types.StringValue("id")}),
		Columns: types.ListValueMust(types.ObjectType{AttrTypes: columnAttrTypes}, []attr.Value{
			types.ObjectValueMust(columnAttrTypes, map[string]attr.Value{
				"name": types.StringValue("id"), "type": types.StringValue("BIGINT"),
				"nullable": types.BoolValue(false), "default": types.StringNull(), "comment": types.StringNull(),
			}),
		}),
		PartitionBy:   types.StringValue(""),
		DistributedBy: types.StringValue("DISTRIBUTED BY HASH(id)"),
		Properties:    types.MapValueMust(types.StringType, map[string]attr.Value{"replication_num": types.StringValue("1")}),
	}
	for _, tc := range []struct {
		name     string
		change   func(*tableResourceModel)
		wantSort bool
		wantErr  string
	}{
		{"database", func(m *tableResourceModel) { m.Database = types.StringValue("other_db") }, false, "database"},
		{"name", func(m *tableResourceModel) { m.Name = types.StringValue("other_events") }, false, "name"},
		{"engine", func(m *tableResourceModel) { m.Engine = types.StringValue("other_engine") }, false, "engine"},
		{"key_type", func(m *tableResourceModel) { m.KeyType = types.StringValue("PRIMARY KEY") }, false, "key_type"},
		{"partition_by", func(m *tableResourceModel) { m.PartitionBy = types.StringValue("PARTITION BY (id)") }, false, "partition_by"},
		{"distributed_by", func(m *tableResourceModel) { m.DistributedBy = types.StringValue("DISTRIBUTED BY RANDOM") }, false, "distributed_by"},
		{"properties", func(m *tableResourceModel) {
			m.Properties = types.MapValueMust(types.StringType, map[string]attr.Value{"replication_num": types.StringValue("2")})
		}, false, "properties"},
		{"duplicate sort key", func(m *tableResourceModel) {
			m.KeyColumns = types.ListValueMust(types.StringType, []attr.Value{types.StringValue("other_id")})
		}, true, ""},
		{"empty sort key", func(m *tableResourceModel) {
			m.KeyColumns = types.ListValueMust(types.StringType, nil)
		}, false, "requires at least one column"},
		{"sort key and columns", func(m *tableResourceModel) {
			m.KeyColumns = types.ListValueMust(types.StringType, []attr.Value{types.StringValue("other_id")})
			m.Columns = types.ListValueMust(types.ObjectType{AttrTypes: columnAttrTypes}, nil)
		}, false, "separately from column definition changes"},
		{"unconfigured computed values", func(m *tableResourceModel) {
			m.KeyColumns = types.ListUnknown(types.StringType)
			m.Engine = types.StringUnknown()
			m.Properties = types.MapUnknown(types.StringType)
			m.Comment = types.StringValue("a new comment")
		}, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := state
			tc.change(&plan)
			sortKeyChanged, err := validateTableUpdate(state, plan)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || sortKeyChanged {
					t.Fatalf("expected only rejection containing %q, got sortKeyChanged=%t, err=%v", tc.wantErr, sortKeyChanged, err)
				}
				return
			}
			if err != nil || sortKeyChanged != tc.wantSort {
				t.Fatalf("expected sortKeyChanged=%t with no error, got %t, %v", tc.wantSort, sortKeyChanged, err)
			}
		})
	}
}
