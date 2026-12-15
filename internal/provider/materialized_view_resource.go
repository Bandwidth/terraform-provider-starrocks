package provider

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/gr8-toolkit/terraform-provider-starrocks/internal/client"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/int64planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                   = &materializedViewResource{}
	_ resource.ResourceWithValidateConfig = &materializedViewResource{}
	_ resource.ResourceWithConfigure      = &materializedViewResource{}
	_ resource.ResourceWithImportState    = &materializedViewResource{}
)

func NewMaterializedViewResource() resource.Resource {
	return &materializedViewResource{}
}

type materializedViewResource struct {
	client *client.Client
}

type materializedViewResourceModel struct {
	Database                    types.String `tfsdk:"database"`
	Name                        types.String `tfsdk:"name"`
	Definition                  types.String `tfsdk:"definition"`
	CreateStatement             types.String `tfsdk:"create_statement"`
	RefreshSchedule             types.String `tfsdk:"refresh_schedule"`
	ReplicationNum              types.Int64  `tfsdk:"replication_num"`
	PartitionRefreshNumber      types.Int64  `tfsdk:"partition_refresh_number"`
	AutoRefreshPartitionsLimit  types.Int64  `tfsdk:"auto_refresh_partitions_limit"`
	PartitionRefreshStrategy    types.String `tfsdk:"partition_refresh_strategy"`
	PartitionTTLNumber          types.Int64  `tfsdk:"partition_ttl_number"`
	PartitionTTL                types.String `tfsdk:"partition_ttl"`
	PartitionRetentionCondition types.String `tfsdk:"partition_retention_condition"`
}

// These are extracted from SHOW CREATE TABLE and set separately from the base definition.
var mvNumericProperties = map[string]func(*materializedViewResourceModel) *types.Int64{
	"replication_num":               func(m *materializedViewResourceModel) *types.Int64 { return &m.ReplicationNum },
	"partition_refresh_number":      func(m *materializedViewResourceModel) *types.Int64 { return &m.PartitionRefreshNumber },
	"auto_refresh_partitions_limit": func(m *materializedViewResourceModel) *types.Int64 { return &m.AutoRefreshPartitionsLimit },
	"partition_ttl_number":          func(m *materializedViewResourceModel) *types.Int64 { return &m.PartitionTTLNumber },
}
var mvTextProperties = map[string]func(*materializedViewResourceModel) *types.String{
	"partition_refresh_strategy":    func(m *materializedViewResourceModel) *types.String { return &m.PartitionRefreshStrategy },
	"partition_ttl":                 func(m *materializedViewResourceModel) *types.String { return &m.PartitionTTL },
	"partition_retention_condition": func(m *materializedViewResourceModel) *types.String { return &m.PartitionRetentionCondition },
}

func (r *materializedViewResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_materialized_view"
}

func (r *materializedViewResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	replace := []planmodifier.String{stringplanmodifier.RequiresReplace()}
	identifierValidators := []validator.String{materializedViewIdentifierValidator{}}
	resp.Schema = schema.Schema{
		MarkdownDescription: "Manages an asynchronous materialized view in the StarRocks internal catalog, targeting StarRocks 4.1.1. " +
			"Refresh and partition maintenance settings can be changed in place. Changes to the SQL definition or replica count replace the view. " +
			"Set the dedicated arguments to manage those settings; they take precedence over inline clauses during creation. " +
			"Omitting a dedicated argument leaves the live setting unmanaged and does not reset it. " +
			"Creation does not wait for the initial data refresh. Synchronous rollups are not supported.",
		Attributes: map[string]schema.Attribute{
			"database": schema.StringAttribute{
				Required:            true,
				MarkdownDescription: "The database in which to create the view. Changing it requires replacement.",
				Validators:          identifierValidators,
				PlanModifiers:       replace,
			},
			"name": schema.StringAttribute{
				Required:            true,
				MarkdownDescription: "The materialized view name within the database. Changing it requires replacement.",
				Validators:          identifierValidators,
				PlanModifiers:       replace,
			},
			"definition": schema.StringAttribute{
				Required: true,
				MarkdownDescription: "The SQL after the view name in a `CREATE MATERIALIZED VIEW` statement, including the `AS` query " +
					"and either `refresh_schedule` or an inline `REFRESH` or `DISTRIBUTED BY` clause to select the asynchronous form. Qualify source tables with their database " +
					"(and catalog for external sources). Use this SQL for the query, physical partitioning, and distribution. " +
					"Changing this string requires replacement.",
				PlanModifiers: replace,
			},
			"refresh_schedule": schema.StringAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Refresh scheme managed in place: `MANUAL`, event-driven `ASYNC`, or `SCHEDULE [START(\"YYYY-MM-DD HH:MM:SS\")] EVERY (INTERVAL n unit)`. " +
					"Overrides an inline refresh scheme while preserving its initial `IMMEDIATE` or `DEFERRED` setting.",
			},
			"replication_num": schema.Int64Attribute{
				Optional: true, Computed: true,
				PlanModifiers:       []planmodifier.Int64{int64planmodifier.RequiresReplaceIfConfigured()},
				MarkdownDescription: "Number of replicas in a shared-nothing cluster. StarRocks 4.1.1 does not support altering this property on a materialized view; changing it requires replacement.",
			},
			"partition_refresh_number": schema.Int64Attribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Maximum partitions per refresh batch when using the strict strategy. Use `-1` to disable batching. Updated in place.",
			},
			"auto_refresh_partitions_limit": schema.Int64Attribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Maximum recent partitions considered by automatic refresh. Requires an automatic refresh scheme. Updated in place.",
			},
			"partition_refresh_strategy": schema.StringAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Partition refresh strategy: `adaptive`, `strict`, or `force`. Updated in place.",
			},
			"partition_ttl_number": schema.Int64Attribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Number of recent partitions to retain. Updated in place.",
			},
			"partition_ttl": schema.StringAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Partition retention duration, for example `7 DAY`. Expired partitions can be dropped from the view. Updated in place.",
			},
			"partition_retention_condition": schema.StringAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "SQL predicate describing which partitions to retain. Updated in place.",
			},
			"create_statement": schema.StringAttribute{
				Computed:            true,
				MarkdownDescription: "The complete server-rendered DDL from `SHOW CREATE TABLE`, including StarRocks defaults.",
			},
		},
	}
}

func (r *materializedViewResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}
	c, ok := req.ProviderData.(*client.Client)
	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected resource configure type",
			fmt.Sprintf("Expected *client.Client, got: %T", req.ProviderData),
		)
		return
	}
	r.client = c
}

func (r *materializedViewResource) ValidateConfig(ctx context.Context, req resource.ValidateConfigRequest, resp *resource.ValidateConfigResponse) {
	var config materializedViewResourceModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if v := config.ReplicationNum; !v.IsNull() && !v.IsUnknown() && v.ValueInt64() < 1 {
		resp.Diagnostics.AddError("Invalid materialized view replication count", "replication_num must be at least 1.")
	}
	if v := config.PartitionRefreshStrategy; !v.IsNull() && !v.IsUnknown() {
		switch v.ValueString() {
		case "adaptive", "strict", "force":
		default:
			resp.Diagnostics.AddError("Invalid partition refresh strategy", "partition_refresh_strategy must be adaptive, strict, or force.")
		}
	}
	schedule := config.RefreshSchedule
	if !schedule.IsUnknown() && !schedule.IsNull() {
		if _, err := client.NormalizeMaterializedViewSchedule(schedule.ValueString()); err != nil {
			resp.Diagnostics.AddError("Invalid materialized view refresh schedule", err.Error())
			return
		}
	}
	if !config.Definition.IsUnknown() && !config.Definition.IsNull() && !schedule.IsUnknown() {
		if _, err := client.BuildMaterializedViewDefinition(config.Definition.ValueString(), schedule.ValueString(), nil); err != nil {
			resp.Diagnostics.AddError("Invalid materialized view definition", err.Error())
		}
	}
}

func (r *materializedViewResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan, config materializedViewResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}

	db, name := plan.Database.ValueString(), plan.Name.ValueString()
	if err := r.client.CreateMaterializedView(ctx, db, name, plan.Definition.ValueString(),
		mvConfiguredSchedule(config, plan), mvConfiguredProperties(config, plan, nil)); err != nil {
		resp.Diagnostics.AddError("Unable to create materialized view", err.Error())
		return
	}

	// Keep the successfully created resource in state even if its first
	// metadata read fails, so a subsequent refresh can recover it.
	plan.CreateStatement = types.StringNull()
	mv, err := r.client.GetMaterializedView(ctx, db, name)
	switch {
	case err != nil:
		resp.Diagnostics.AddError("Unable to read created materialized view", err.Error())
	case mv == nil:
		resp.Diagnostics.AddError("Materialized view not found after creation", db+"."+name)
	default:
		if err := mvReadSettings(mv, &plan); err != nil {
			resp.Diagnostics.AddError("Unable to read materialized view settings", err.Error())
		}
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *materializedViewResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state materializedViewResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	mv, err := r.client.GetMaterializedView(ctx, state.Database.ValueString(), state.Name.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Unable to read materialized view", err.Error())
		return
	}
	if mv == nil {
		resp.State.RemoveResource(ctx)
		return
	}

	if oldDDL := state.CreateStatement.ValueString(); oldDDL != "" && oldDDL != mv.CreateStatement {
		changed, err := mvStructuralDrift(oldDDL, mv)
		if err != nil {
			resp.Diagnostics.AddError("Unable to compare materialized view definitions", err.Error())
			return
		}
		if changed {
			state.Definition = types.StringValue(mv.Definition)
		}
	}
	if err := mvReadSettings(mv, &state); err != nil {
		resp.Diagnostics.AddError("Unable to read materialized view settings", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func (r *materializedViewResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, prior, config materializedViewResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &prior)...)
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}

	db, name := plan.Database.ValueString(), plan.Name.ValueString()
	schedule := ""
	if !config.RefreshSchedule.IsNull() && !mvSchedulesEqual(plan.RefreshSchedule.ValueString(), prior.RefreshSchedule.ValueString()) {
		schedule = plan.RefreshSchedule.ValueString()
	}
	properties := mvConfiguredProperties(config, plan, &prior)
	// Replication is intentionally absent from ALTER requests, even if the
	// user configured it with the same value as the existing view.
	delete(properties, "replication_num")
	if err := r.client.AlterMaterializedView(ctx, db, name, schedule, properties); err != nil {
		resp.Diagnostics.AddError("Unable to update materialized view", err.Error())
		return
	}
	mv, err := r.client.GetMaterializedView(ctx, db, name)
	if err != nil {
		resp.Diagnostics.AddError("Unable to read updated materialized view", err.Error())
		return
	}
	if mv == nil {
		resp.Diagnostics.AddError("Materialized view not found after update", db+"."+name)
		return
	}
	if err := mvReadSettings(mv, &plan); err != nil {
		resp.Diagnostics.AddError("Unable to read materialized view settings", err.Error())
		return
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *materializedViewResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state materializedViewResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	if err := r.client.DropMaterializedView(ctx, state.Database.ValueString(), state.Name.ValueString()); err != nil {
		resp.Diagnostics.AddError("Unable to delete materialized view", err.Error())
	}
}

func (r *materializedViewResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	db, name, ok := strings.Cut(req.ID, ".")
	if !ok || !validMaterializedViewIdentifier(db) || !validMaterializedViewIdentifier(name) {
		resp.Diagnostics.AddError("Invalid import ID", fmt.Sprintf("Expected \"database.name\", got %q.", req.ID))
		return
	}

	mv, err := r.client.GetMaterializedView(ctx, db, name)
	if err != nil {
		resp.Diagnostics.AddError("Unable to import materialized view", err.Error())
		return
	}
	if mv == nil {
		resp.Diagnostics.AddError("Materialized view not found", fmt.Sprintf("No asynchronous materialized view %q in database %q.", name, db))
		return
	}

	state := materializedViewResourceModel{
		Database:        types.StringValue(db),
		Name:            types.StringValue(name),
		Definition:      types.StringValue(mv.Definition),
		CreateStatement: types.StringValue(mv.CreateStatement),
	}
	if err := mvReadSettings(mv, &state); err != nil {
		resp.Diagnostics.AddError("Unable to import materialized view settings", err.Error())
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func validMaterializedViewIdentifier(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && !strings.ContainsAny(s, ".\x00")
}

type materializedViewIdentifierValidator struct{}

func (materializedViewIdentifierValidator) Description(context.Context) string {
	return "Must be a non-empty, unqualified name without surrounding whitespace."
}

func (v materializedViewIdentifierValidator) MarkdownDescription(ctx context.Context) string {
	return v.Description(ctx)
}

func (v materializedViewIdentifierValidator) ValidateString(ctx context.Context, req validator.StringRequest, resp *validator.StringResponse) {
	if !req.ConfigValue.IsNull() && !req.ConfigValue.IsUnknown() && !validMaterializedViewIdentifier(req.ConfigValue.ValueString()) {
		resp.Diagnostics.AddAttributeError(req.Path, "Invalid materialized view identifier", v.Description(ctx))
	}
}

func mvConfiguredSchedule(config, plan materializedViewResourceModel) string {
	if config.RefreshSchedule.IsNull() {
		return ""
	}
	return plan.RefreshSchedule.ValueString()
}

// Only explicit settings are written. Removing an override leaves StarRocks'
// current value in place; the next refresh still reports the live setting.
func mvConfiguredProperties(config, plan materializedViewResourceModel, prior *materializedViewResourceModel) map[string]string {
	properties := make(map[string]string)
	for name, field := range mvNumericProperties {
		value := *field(&plan)
		if !field(&config).IsNull() && !value.IsNull() && !value.IsUnknown() && (prior == nil || !value.Equal(*field(prior))) {
			properties[name] = strconv.FormatInt(value.ValueInt64(), 10)
		}
	}
	for name, field := range mvTextProperties {
		value := *field(&plan)
		if !field(&config).IsNull() && !value.IsNull() && !value.IsUnknown() && (prior == nil || !value.Equal(*field(prior))) {
			properties[name] = value.ValueString()
		}
	}
	return properties
}

func mvSchedulesEqual(a, b string) bool {
	x, xErr := client.NormalizeMaterializedViewSchedule(a)
	y, yErr := client.NormalizeMaterializedViewSchedule(b)
	return xErr == nil && yErr == nil && x == y
}

func mvReadSettings(mv *client.MaterializedViewDef, state *materializedViewResourceModel) error {
	ddl, err := client.ParseMaterializedViewDDL(mv.Definition)
	if err != nil {
		return err
	}
	canonical, err := client.NormalizeMaterializedViewSchedule(ddl.Schedule)
	if err != nil {
		// Preserve opaque modes in definition, rather than reporting an
		// unconfigurable schedule (e.g. an incremental materialized view).
		state.RefreshSchedule = types.StringNull()
	} else if !mvSchedulesEqual(state.RefreshSchedule.ValueString(), canonical) {
		state.RefreshSchedule = types.StringValue(canonical)
	}

	for name, field := range mvNumericProperties {
		v, ok := ddl.Properties[name]
		if !ok {
			*field(state) = types.Int64Null()
			continue
		}
		number, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid %s in server DDL: %w", name, err)
		}
		*field(state) = types.Int64Value(number)
	}
	for name, field := range mvTextProperties {
		v, ok := ddl.Properties[name]
		if ok {
			*field(state) = types.StringValue(v)
		} else {
			*field(state) = types.StringNull()
		}
	}
	state.CreateStatement = types.StringValue(mv.CreateStatement)
	return nil
}

func mvStructuralDrift(oldSQL string, current *client.MaterializedViewDef) (bool, error) {
	prefix, ok := strings.CutSuffix(strings.TrimSpace(current.CreateStatement), current.Definition)
	if !ok || !strings.HasPrefix(oldSQL, prefix) {
		return true, nil
	}
	old, err := client.ParseMaterializedViewDDL(strings.TrimPrefix(oldSQL, prefix))
	if err != nil {
		return false, err
	}
	live, err := client.ParseMaterializedViewDDL(current.Definition)
	if err != nil {
		return false, err
	}
	keys := make([]string, 0, len(mvNumericProperties)+len(mvTextProperties))
	for name := range mvNumericProperties {
		keys = append(keys, name)
	}
	for name := range mvTextProperties {
		keys = append(keys, name)
	}
	return old.StructuralDefinition(keys) != live.StructuralDefinition(keys), nil
}
