package provider

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/gr8-toolkit/terraform-provider-starrocks/internal/client"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                   = &routineLoadResource{}
	_ resource.ResourceWithConfigure      = &routineLoadResource{}
	_ resource.ResourceWithImportState    = &routineLoadResource{}
	_ resource.ResourceWithValidateConfig = &routineLoadResource{}
	_ resource.ResourceWithModifyPlan     = &routineLoadResource{}
)

func NewRoutineLoadResource() resource.Resource { return &routineLoadResource{} }

type routineLoadResource struct{ client *client.Client }

type routineLoadModel struct {
	Database            types.String `tfsdk:"database"`
	Name                types.String `tfsdk:"name"`
	Table               types.String `tfsdk:"table"`
	SourceType          types.String `tfsdk:"source_type"`
	Properties          types.Map    `tfsdk:"properties"`
	SourceProperties    types.Map    `tfsdk:"source_properties"`
	ColumnSeparator     types.String `tfsdk:"column_separator"`
	RowDelimiter        types.String `tfsdk:"row_delimiter"`
	Columns             types.String `tfsdk:"columns"`
	Where               types.String `tfsdk:"where"`
	Partitions          types.List   `tfsdk:"partitions"`
	TemporaryPartitions types.Bool   `tfsdk:"temporary_partitions"`
	Paused              types.Bool   `tfsdk:"paused"`
	JobID               types.String `tfsdk:"job_id"`
	Status              types.String `tfsdk:"status"`
}

func (r *routineLoadResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_routine_load"
}

func (r *routineLoadResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	identity := func(description string) schema.StringAttribute {
		return schema.StringAttribute{
			Required: true, MarkdownDescription: description + " Changing this requires replacement.",
			PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
		}
	}
	resp.Schema = schema.Schema{
		MarkdownDescription: "Manages a Kafka or Pulsar Routine Load job in StarRocks 4.1.1. " +
			"Terraform pauses an active job before altering it and restores its prior running/paused state unless `paused` is configured. " +
			"Removing an optional setting stops managing it; it does not reset it on the server. Destroy stops the job without deleting loaded rows.",
		Attributes: map[string]schema.Attribute{
			"database":    identity("Database containing the job and its destination table."),
			"name":        identity("Routine Load job name."),
			"table":       identity("Destination table name in the database."),
			"source_type": identity("Streaming source type: `KAFKA` or `PULSAR`."),
			"properties": schema.MapAttribute{
				Optional: true, ElementType: types.StringType,
				MarkdownDescription: "StarRocks job properties as string key/value pairs. " +
					"The 4.1.1 ALTER-supported keys change in place. Changing a create-only value requires replacement.",
			},
			"source_properties": schema.MapAttribute{
				Required: true, Sensitive: true, ElementType: types.StringType,
				MarkdownDescription: "Source settings, including `property.*` client options. Credentials are sensitive, but values still reside in Terraform state. " +
					"Changing the topic, Pulsar endpoint or subscription, or assigned source partitions requires replacement. " +
					"Changing offsets/initial positions seeks the configured partitions once; live progress is not managed.",
			},
			"column_separator": schema.StringAttribute{
				Optional: true, MarkdownDescription: "CSV column separator. Updated in place.",
			},
			"row_delimiter": schema.StringAttribute{
				Optional: true, MarkdownDescription: "CSV row delimiter. Updated in place.",
			},
			"columns": schema.StringAttribute{
				Optional: true, MarkdownDescription: "Comma-separated SQL column mappings, without the enclosing `COLUMNS (...)` clause. Updated in place.",
			},
			"where": schema.StringAttribute{
				Optional: true, MarkdownDescription: "SQL predicate without the `WHERE` keyword. Updated in place.",
			},
			"partitions": schema.ListAttribute{
				Optional: true, ElementType: types.StringType,
				MarkdownDescription: "Destination table partitions, not the source stream's partitions. Updated in place.",
			},
			"temporary_partitions": schema.BoolAttribute{
				Optional: true, MarkdownDescription: "Use temporary destination partitions. Only valid with `partitions`. Temporary partition selection for Pulsar jobs is not observable on 4.1.1.",
			},
			"paused": schema.BoolAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "Whether to keep the job paused. Set to `false` to explicitly manage the active state. " +
					"New jobs start automatically and can consume data before Terraform pauses them.",
			},
			"job_id": schema.StringAttribute{Computed: true, MarkdownDescription: "Server-assigned Routine Load job ID."},
			"status": schema.StringAttribute{Computed: true, MarkdownDescription: "Observed server job status, such as `RUNNING`, `NEED_SCHEDULE`, or `PAUSED`."},
		},
	}
}

func (r *routineLoadResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}
	c, ok := req.ProviderData.(*client.Client)
	if !ok {
		resp.Diagnostics.AddError("Unexpected Routine Load configure type", fmt.Sprintf("Expected *client.Client, got %T.", req.ProviderData))
		return
	}
	r.client = c
}

func (r *routineLoadResource) ValidateConfig(ctx context.Context, req resource.ValidateConfigRequest, resp *resource.ValidateConfigResponse) {
	var m routineLoadModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	for _, field := range []struct {
		name string
		val  types.String
	}{{"database", m.Database}, {"name", m.Name}, {"table", m.Table}} {
		if !field.val.IsUnknown() && !field.val.IsNull() && !validRoutineLoadIdentifier(field.val.ValueString()) {
			resp.Diagnostics.AddAttributeError(path.Root(field.name), "Invalid identifier", "Use a non-empty, unqualified name without surrounding whitespace.")
		}
	}
	for _, v := range []interface{ IsUnknown() bool }{
		m.SourceType, m.SourceProperties, m.Properties, m.ColumnSeparator, m.RowDelimiter, m.Columns, m.Where, m.Partitions, m.TemporaryPartitions,
	} {
		if v.IsUnknown() {
			return
		}
	}
	for _, v := range m.SourceProperties.Elements() {
		if v.IsUnknown() {
			return
		}
	}
	for _, v := range m.Properties.Elements() {
		if v.IsUnknown() {
			return
		}
	}
	for _, v := range m.Partitions.Elements() {
		if v.IsUnknown() {
			return
		}
	}
	if m.SourceType.IsNull() || m.SourceProperties.IsNull() {
		return // required field diagnostics are handled by the framework
	}
	d, dg := routineLoadDefFromModel(ctx, m)
	resp.Diagnostics.Append(dg...)
	if !resp.Diagnostics.HasError() {
		if err := client.ValidateRoutineLoadDefinition(d); err != nil {
			resp.Diagnostics.AddError("Invalid Routine Load configuration", err.Error())
		}
	}
}

func validRoutineLoadIdentifier(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && !strings.ContainsAny(s, ".\x00")
}

// ALTER accepts a property patch, not the whole map. Removed keys generally
// stop being managed. The exception is source partition assignment, for which
// removing an explicit list changes the job from pinned to automatic.
func (r *routineLoadResource) ModifyPlan(ctx context.Context, req resource.ModifyPlanRequest, resp *resource.ModifyPlanResponse) {
	if req.State.Raw.IsNull() || req.Plan.Raw.IsNull() {
		return
	}
	var prior, plan routineLoadModel
	resp.Diagnostics.Append(req.State.Get(ctx, &prior)...)
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if !plan.Properties.IsUnknown() {
		old := prior.Properties.Elements()
		for key, value := range plan.Properties.Elements() {
			previous, ok := old[key]
			if !client.RoutineLoadPropertyMutable(key) && (!ok || !previous.Equal(value)) {
				resp.RequiresReplace = append(resp.RequiresReplace, path.Root("properties").AtMapKey(key))
			}
		}
	}
	if !plan.SourceProperties.IsUnknown() && !plan.SourceType.IsUnknown() {
		old, next := prior.SourceProperties.Elements(), plan.SourceProperties.Elements()
		partitions, _ := client.RoutineLoadSourcePositionKeys(plan.SourceType.ValueString())
		for key, value := range next {
			previous, ok := old[key]
			if !client.RoutineLoadSourcePropertyMutable(plan.SourceType.ValueString(), key) && (!ok || !previous.Equal(value)) {
				resp.RequiresReplace = append(resp.RequiresReplace, path.Root("source_properties").AtMapKey(key))
			}
		}
		if _, had := old[partitions]; had && next[partitions] == nil {
			resp.RequiresReplace = append(resp.RequiresReplace, path.Root("source_properties"))
		}
	}
}

func (r *routineLoadResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan routineLoadModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}
	d, dg := routineLoadDefFromModel(ctx, plan)
	resp.Diagnostics.Append(dg...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.client.CreateRoutineLoad(ctx, d); err != nil {
		resp.Diagnostics.AddError("Unable to create Routine Load job", err.Error())
		return
	}
	wantPaused := plan.Paused.ValueBool()
	job, err := r.client.GetRoutineLoad(ctx, d.Database, d.Name)
	if !recordRoutineLoadJob(ctx, &plan, job, err, &resp.Diagnostics) {
		// Keep the identity if CREATE succeeded but immediate readback failed.
		plan.JobID = types.StringNull()
		plan.Status = types.StringNull()
		if plan.Paused.IsUnknown() {
			plan.Paused = types.BoolNull()
		}
		resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
		return
	}
	if wantPaused && !job.Paused() {
		if err := r.client.PauseRoutineLoad(ctx, d.Database, d.Name); err != nil {
			resp.Diagnostics.AddError("Unable to pause new Routine Load job", err.Error())
		} else {
			job, err = r.client.GetRoutineLoad(ctx, d.Database, d.Name)
			recordRoutineLoadJob(ctx, &plan, job, err, &resp.Diagnostics)
		}
	}
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *routineLoadResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state routineLoadModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	job, err := r.client.GetRoutineLoad(ctx, state.Database.ValueString(), state.Name.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Unable to read Routine Load job", err.Error())
		return
	}
	if job == nil || differentRoutineLoadJob(state, job) {
		resp.State.RemoveResource(ctx)
		return
	}
	resp.Diagnostics.Append(syncRoutineLoadJob(ctx, &state, job, false)...)
	resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
}

func differentRoutineLoadJob(state routineLoadModel, job *client.RoutineLoadJob) bool {
	return state.JobID.ValueString() != "" && state.JobID.ValueString() != job.ID
}

func (r *routineLoadResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var prior, plan, config routineLoadModel
	resp.Diagnostics.Append(req.State.Get(ctx, &prior)...)
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	d, dg := routineLoadDefFromModel(ctx, plan)
	old, oldDG := routineLoadDefFromModel(ctx, prior)
	resp.Diagnostics.Append(dg...)
	resp.Diagnostics.Append(oldDG...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := client.ValidateRoutineLoadDefinition(d); err != nil {
		resp.Diagnostics.AddError("Invalid Routine Load configuration", err.Error())
		return
	}
	patch, changed := routineLoadPatch(d, old)
	job, err := r.client.GetRoutineLoad(ctx, d.Database, d.Name)
	if err != nil || job == nil || differentRoutineLoadJob(prior, job) {
		if err == nil {
			err = fmt.Errorf("the original job %s.%s is no longer present; refresh state and plan again", d.Database, d.Name)
		}
		resp.Diagnostics.AddError("Unable to update Routine Load job", err.Error())
		return
	}
	wantPaused := job.Paused()
	if !config.Paused.IsNull() {
		wantPaused = plan.Paused.ValueBool()
	}
	isPaused := job.Paused()
	if (changed || wantPaused) && !isPaused {
		if err := r.client.PauseRoutineLoad(ctx, d.Database, d.Name); err != nil {
			resp.Diagnostics.AddError("Unable to pause Routine Load job", err.Error())
			return
		}
		isPaused = true
	}
	if changed {
		if err := r.client.AlterRoutineLoad(ctx, patch); err != nil {
			resp.Diagnostics.AddError("Unable to alter Routine Load job", err.Error()+" The job was left paused; correct the configuration before resuming it.")
			return
		}
	}
	if isPaused && !wantPaused {
		if err := r.client.ResumeRoutineLoad(ctx, d.Database, d.Name); err != nil {
			resp.Diagnostics.AddError("Unable to resume Routine Load job", err.Error())
			return
		}
	}
	job, err = r.client.GetRoutineLoad(ctx, d.Database, d.Name)
	if recordRoutineLoadJob(ctx, &plan, job, err, &resp.Diagnostics) {
		resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	}
}

func (r *routineLoadResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state routineLoadModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	db, name := state.Database.ValueString(), state.Name.ValueString()
	job, err := r.client.GetRoutineLoad(ctx, db, name)
	if err == nil && job != nil && !differentRoutineLoadJob(state, job) {
		err = r.client.StopRoutineLoad(ctx, db, name)
	}
	if err != nil {
		resp.Diagnostics.AddError("Unable to stop Routine Load job", err.Error())
	}
}

func (r *routineLoadResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	db, name, ok := strings.Cut(req.ID, ".")
	if !ok || !validRoutineLoadIdentifier(db) || !validRoutineLoadIdentifier(name) {
		resp.Diagnostics.AddError("Invalid Routine Load import ID", "Use database.name.")
		return
	}
	job, err := r.client.GetRoutineLoad(ctx, db, name)
	if err != nil {
		resp.Diagnostics.AddError("Unable to import Routine Load job", err.Error())
		return
	}
	if job == nil {
		resp.Diagnostics.AddError("Routine Load job not found", "Import requires a non-stopped, non-cancelled job.")
		return
	}
	state := routineLoadModel{Database: types.StringValue(db), Name: types.StringValue(name)}
	resp.Diagnostics.Append(syncRoutineLoadJob(ctx, &state, job, true)...)
	if !resp.Diagnostics.HasError() {
		resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
	}
}

func recordRoutineLoadJob(ctx context.Context, state *routineLoadModel, job *client.RoutineLoadJob, err error, diagnostics *diag.Diagnostics) bool {
	if err != nil {
		diagnostics.AddError("Unable to read Routine Load job after applying changes", err.Error())
		return false
	}
	if job == nil {
		diagnostics.AddError("Routine Load job not found after applying changes", "The job may have stopped or been cancelled by StarRocks.")
		return false
	}
	diagnostics.Append(syncRoutineLoadJob(ctx, state, job, false)...)
	return !diagnostics.HasError()
}

func routineLoadDefFromModel(ctx context.Context, m routineLoadModel) (client.RoutineLoadDef, diag.Diagnostics) {
	d := client.RoutineLoadDef{
		Database: m.Database.ValueString(), Name: m.Name.ValueString(), Table: m.Table.ValueString(),
		SourceType: m.SourceType.ValueString(), TemporaryPartitions: m.TemporaryPartitions.ValueBool(),
		ColumnSeparator: m.ColumnSeparator.ValueStringPointer(), RowDelimiter: m.RowDelimiter.ValueStringPointer(),
		Columns: m.Columns.ValueStringPointer(), Where: m.Where.ValueStringPointer(),
	}
	var diags diag.Diagnostics
	if !m.Properties.IsNull() {
		diags.Append(m.Properties.ElementsAs(ctx, &d.Properties, false)...)
	}
	if !m.SourceProperties.IsNull() {
		diags.Append(m.SourceProperties.ElementsAs(ctx, &d.SourceProperties, false)...)
	}
	if !m.Partitions.IsNull() {
		diags.Append(m.Partitions.ElementsAs(ctx, &d.Partitions, false)...)
	}
	return d, diags
}

func routineLoadPatch(next, old client.RoutineLoadDef) (client.RoutineLoadDef, bool) {
	p := client.RoutineLoadDef{
		Database: next.Database, Name: next.Name, SourceType: next.SourceType,
		Properties: map[string]string{}, SourceProperties: map[string]string{},
	}
	for key, value := range next.Properties {
		if prev, ok := old.Properties[key]; (!ok || value != prev) && client.RoutineLoadPropertyMutable(key) {
			p.Properties[key] = value
		}
	}
	// Changing just one timeout sends the other if explicitly managed, since
	// StarRocks otherwise derives it using the default 4:1 ratio.
	if _, consume := p.Properties["task_consume_second"]; consume {
		if v, ok := next.Properties["task_timeout_second"]; ok {
			p.Properties["task_timeout_second"] = v
		}
	}
	if _, timeout := p.Properties["task_timeout_second"]; timeout {
		if v, ok := next.Properties["task_consume_second"]; ok {
			p.Properties["task_consume_second"] = v
		}
	}
	for key, value := range next.SourceProperties {
		if prev, ok := old.SourceProperties[key]; (!ok || value != prev) && client.RoutineLoadSourcePropertyMutable(next.SourceType, key) {
			p.SourceProperties[key] = value
		}
	}
	partitions, position := client.RoutineLoadSourcePositionKeys(next.SourceType)
	if _, ok := p.SourceProperties[position]; ok {
		p.SourceProperties[partitions] = next.SourceProperties[partitions]
	}

	for _, field := range []struct {
		next, old *string
		out       **string
	}{
		{next.ColumnSeparator, old.ColumnSeparator, &p.ColumnSeparator},
		{next.RowDelimiter, old.RowDelimiter, &p.RowDelimiter},
		{next.Columns, old.Columns, &p.Columns},
		{next.Where, old.Where, &p.Where},
	} {
		if field.next != nil && (field.old == nil || *field.next != *field.old) {
			*field.out = field.next
		}
	}
	if len(next.Partitions) > 0 && (!slices.Equal(next.Partitions, old.Partitions) || next.TemporaryPartitions != old.TemporaryPartitions) {
		p.Partitions, p.TemporaryPartitions = next.Partitions, next.TemporaryPartitions
	}
	changed := len(p.Properties) != 0 || len(p.SourceProperties) != 0 || len(p.Partitions) != 0 ||
		p.ColumnSeparator != nil || p.RowDelimiter != nil || p.Columns != nil || p.Where != nil
	return p, changed
}

func syncRoutineLoadJob(ctx context.Context, m *routineLoadModel, job *client.RoutineLoadJob, importing bool) diag.Diagnostics {
	var diags diag.Diagnostics
	m.JobID, m.Status, m.Paused = types.StringValue(job.ID), types.StringValue(job.Status), types.BoolValue(job.Paused())
	m.Table, m.SourceType = types.StringValue(job.Table), types.StringValue(job.SourceType)

	if importing {
		properties := maps.Clone(job.Properties)
		for _, key := range []string{"enclose", "escape"} {
			if properties[key] == "\x00" {
				delete(properties, key)
			}
		}
		source := maps.Clone(job.SourceProperties)
		// Custom options may be masked, implicit (for example, Kafka's
		// autogenerated group id), or write-only. Don't adopt them on import.
		for key := range source {
			if strings.HasPrefix(key, "property.") {
				delete(source, key)
			}
		}
		var dg diag.Diagnostics
		m.Properties, dg = types.MapValueFrom(ctx, types.StringType, properties)
		diags.Append(dg...)
		m.SourceProperties, dg = types.MapValueFrom(ctx, types.StringType, source)
		diags.Append(dg...)
	} else {
		syncRoutineLoadMap(ctx, &m.Properties, job.Properties, routineLoadPropertyEquivalent, &diags)
		syncRoutineLoadMap(ctx, &m.SourceProperties, job.SourceProperties, routineLoadSourceEquivalent, &diags)
	}

	for _, field := range []struct {
		current *types.String
		live    *string
		expr    bool
	}{
		{&m.ColumnSeparator, job.ColumnSeparator, false}, {&m.RowDelimiter, job.RowDelimiter, false},
		{&m.Columns, job.Columns, true}, {&m.Where, job.Where, true},
	} {
		if (field.current == &m.Columns && job.ColumnsUnobservable) || (!importing && field.current.IsNull()) {
			continue
		}
		if field.live == nil {
			if importing || field.expr {
				*field.current = types.StringNull()
			}
		} else if !field.expr || !client.RoutineLoadExpressionsEqual(field.current.ValueString(), *field.live) {
			*field.current = types.StringValue(*field.live)
		}
	}
	if importing || !m.Partitions.IsNull() {
		if len(job.Partitions) == 0 {
			m.Partitions = types.ListNull(types.StringType)
		} else {
			var dg diag.Diagnostics
			m.Partitions, dg = types.ListValueFrom(ctx, types.StringType, job.Partitions)
			diags.Append(dg...)
		}
	}
	if (importing || !m.TemporaryPartitions.IsNull()) && job.TemporaryPartitionsObserved != nil {
		m.TemporaryPartitions = types.BoolPointerValue(job.TemporaryPartitionsObserved)
	}
	return diags
}

func syncRoutineLoadMap(ctx context.Context, state *types.Map, live map[string]string,
	equivalent func(string, string, string) bool, diags *diag.Diagnostics,
) {
	if state.IsNull() {
		return
	}
	prior := map[string]string{}
	diags.Append(state.ElementsAs(ctx, &prior, false)...)
	if diags.HasError() {
		return
	}
	for key, value := range prior {
		if actual, ok := live[key]; ok && !equivalent(key, value, actual) {
			prior[key] = actual
		}
	}
	next, dg := types.MapValueFrom(ctx, types.StringType, prior)
	diags.Append(dg...)
	*state = next
}

func routineLoadPropertyEquivalent(key, configured, live string) bool {
	if configured == live {
		return true
	}
	switch key {
	case "desired_concurrent_number", "max_error_number", "max_batch_interval", "max_batch_rows",
		"log_rejected_record_num", "task_consume_second", "task_timeout_second":
		a, ae := strconv.ParseInt(configured, 10, 64)
		b, be := strconv.ParseInt(live, 10, 64)
		return ae == nil && be == nil && a == b
	case "max_filter_ratio":
		a, ae := strconv.ParseFloat(configured, 64)
		b, be := strconv.ParseFloat(live, 64)
		return ae == nil && be == nil && a == b
	case "format", "strict_mode", "strip_outer_array", "trim_space", "partial_update", "pause_on_fatal_parse_error":
		return strings.EqualFold(configured, live)
	case "timezone":
		normalize := func(v string) string {
			h, m, ok := strings.Cut(v, ":")
			if ok && len(h) < 3 {
				if strings.HasPrefix(h, "+") || strings.HasPrefix(h, "-") {
					return h[:1] + "0" + h[1:] + ":" + m
				}
				return "+0" + h + ":" + m
			}
			return v
		}
		return normalize(configured) == normalize(live)
	}
	return false
}

func routineLoadSourceEquivalent(key, configured, live string) bool {
	switch key {
	case "kafka_broker_list", "kafka_topic", "pulsar_service_url", "pulsar_topic", "pulsar_subscription":
		return strings.ReplaceAll(configured, " ", "") == strings.ReplaceAll(live, " ", "")
	default:
		return configured == live
	}
}
