package provider

import (
	"context"
	"fmt"
	"strings"

	"github.com/gr8-toolkit/terraform-provider-starrocks/internal/client"
	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
)

var (
	_ resource.Resource                   = &viewResource{}
	_ resource.ResourceWithConfigure      = &viewResource{}
	_ resource.ResourceWithImportState    = &viewResource{}
	_ resource.ResourceWithValidateConfig = &viewResource{}
)

type viewResource struct{ client *client.Client }

func NewViewResource() resource.Resource { return &viewResource{} }

type viewResourceModel struct {
	Database        types.String `tfsdk:"database"`
	Name            types.String `tfsdk:"name"`
	Query           types.String `tfsdk:"query"`
	Columns         types.List   `tfsdk:"columns"`
	OutputColumns   types.List   `tfsdk:"output_columns"`
	Comment         types.String `tfsdk:"comment"`
	Security        types.String `tfsdk:"security"`
	CreateStatement types.String `tfsdk:"create_statement"`
}

type viewColumnModel struct {
	Name    types.String `tfsdk:"name"`
	Comment types.String `tfsdk:"comment"`
}

var viewColumnType = types.ObjectType{AttrTypes: map[string]attr.Type{
	"name": types.StringType, "comment": types.StringType,
}}

func (r *viewResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_view"
}

func (r *viewResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	identity := func(description string) schema.StringAttribute {
		return schema.StringAttribute{
			Required: true, MarkdownDescription: description + " Changing it requires replacement.",
			PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
		}
	}
	resp.Schema = schema.Schema{
		MarkdownDescription: "Manages a regular (non-materialized) SQL view in the internal StarRocks catalog, targeting StarRocks 4.1.1. " +
			"Query, column, comment, and security changes are applied without Terraform replacing the view.",
		Attributes: map[string]schema.Attribute{
			"database": identity("The database containing the view."),
			"name":     identity("The view name within the database."),
			"query": schema.StringAttribute{
				Required: true,
				MarkdownDescription: "The SELECT query without the leading `AS` or `CREATE VIEW`. " +
					"Qualify referenced tables and views with their database (and catalog for external sources). Updated in place.",
			},
			"columns": schema.ListNestedAttribute{
				Optional: true,
				MarkdownDescription: "Ordered aliases and optional comments for the query's output columns. " +
					"If omitted, StarRocks derives columns at creation or when the query changes. Updated in place.",
				NestedObject: schema.NestedAttributeObject{Attributes: map[string]schema.Attribute{
					"name": schema.StringAttribute{Required: true, MarkdownDescription: "The output column alias."},
					"comment": schema.StringAttribute{
						Optional:            true,
						MarkdownDescription: "Optional comment for this output column.",
					},
				}},
			},
			"output_columns": schema.ListNestedAttribute{
				Computed:            true,
				MarkdownDescription: "The actual ordered columns and comments reported by StarRocks, including inferred columns.",
				NestedObject: schema.NestedAttributeObject{Attributes: map[string]schema.Attribute{
					"name":    schema.StringAttribute{Computed: true, MarkdownDescription: "Output column name."},
					"comment": schema.StringAttribute{Computed: true, MarkdownDescription: "Output column comment."},
				}},
			},
			"comment": schema.StringAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "View comment. Omit to leave it unmanaged or set to an empty string to clear it. Updated in place.",
			},
			"security": schema.StringAttribute{
				Optional: true, Computed: true,
				MarkdownDescription: "StarRocks view security mode: `NONE` or `INVOKER`. Defaults to the server's setting for new views. Updated in place.",
			},
			"create_statement": schema.StringAttribute{
				Computed: true, MarkdownDescription: "Server-rendered DDL for the view.",
			},
		},
	}
}

func (r *viewResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}
	c, ok := req.ProviderData.(*client.Client)
	if !ok {
		resp.Diagnostics.AddError("Unexpected view configure type", fmt.Sprintf("Expected *client.Client, got %T.", req.ProviderData))
		return
	}
	r.client = c
}

func validViewName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && !strings.ContainsAny(s, ".\x00")
}

func (r *viewResource) ValidateConfig(ctx context.Context, req resource.ValidateConfigRequest, resp *resource.ValidateConfigResponse) {
	var m viewResourceModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &m)...)
	if resp.Diagnostics.HasError() {
		return
	}
	for _, field := range []struct {
		name string
		val  types.String
	}{{"database", m.Database}, {"name", m.Name}} {
		if !field.val.IsNull() && !field.val.IsUnknown() && !validViewName(field.val.ValueString()) {
			resp.Diagnostics.AddAttributeError(path.Root(field.name), "Invalid view identifier", "Use a non-empty, unqualified name without surrounding whitespace.")
		}
	}
	if !m.Query.IsUnknown() && !m.Query.IsNull() {
		if err := client.ValidateViewQuery(m.Query.ValueString()); err != nil {
			resp.Diagnostics.AddAttributeError(path.Root("query"), "Invalid view query", err.Error())
		}
	}
	if !m.Security.IsUnknown() && !m.Security.IsNull() && !client.ValidViewSecurity(m.Security.ValueString()) {
		resp.Diagnostics.AddAttributeError(path.Root("security"), "Invalid view security", "Use NONE or INVOKER.")
	}
	if !m.Columns.IsNull() && !m.Columns.IsUnknown() {
		if len(m.Columns.Elements()) == 0 {
			resp.Diagnostics.AddAttributeError(path.Root("columns"), "Empty view columns", "Omit columns to infer them from the query, or specify at least one alias.")
		}
	}
}

func (r *viewResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan viewResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	def, dg := viewDefFromModel(ctx, plan)
	resp.Diagnostics.Append(dg...)
	if resp.Diagnostics.HasError() {
		return
	}
	db, name := plan.Database.ValueString(), plan.Name.ValueString()
	if err := r.client.CreateView(ctx, db, name, def); err != nil {
		resp.Diagnostics.AddError("Unable to create view", err.Error())
		return
	}
	// Keep the identity in state if the DDL succeeded but readback failed.
	plan.OutputColumns = types.ListNull(viewColumnType)
	if plan.Comment.IsUnknown() {
		plan.Comment = types.StringNull()
	}
	if plan.Security.IsUnknown() {
		plan.Security = types.StringNull()
	}
	plan.CreateStatement = types.StringNull()
	r.readAppliedView(ctx, &plan, &resp.Diagnostics)
	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *viewResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var state viewResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	view, err := r.client.GetView(ctx, state.Database.ValueString(), state.Name.ValueString())
	if err != nil {
		resp.Diagnostics.AddError("Unable to read view", err.Error())
		return
	}
	if view == nil {
		resp.State.RemoveResource(ctx)
		return
	}
	// Compare normalized server queries instead of comparing SHOW CREATE
	// with authored SQL, which can differ in whitespace and terminators.
	if priorDDL := state.CreateStatement.ValueString(); priorDDL != "" && priorDDL != view.CreateStatement {
		prior, err := client.ParseViewDDL(priorDDL)
		if err != nil {
			resp.Diagnostics.AddError("Unable to compare view definitions", err.Error())
			return
		}
		if prior.Query != view.Query {
			state.Query = types.StringValue(view.Query)
		}
	}
	resp.Diagnostics.Append(setObservedView(ctx, &state, view)...)
	if !resp.Diagnostics.HasError() {
		resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
	}
}

func (r *viewResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan, prior, config viewResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	resp.Diagnostics.Append(req.State.Get(ctx, &prior)...)
	resp.Diagnostics.Append(req.Config.Get(ctx, &config)...)
	if resp.Diagnostics.HasError() {
		return
	}
	queryChanged := !plan.Query.Equal(prior.Query)
	columnsChanged := !config.Columns.IsNull() && !plan.Columns.Equal(prior.Columns)
	commentChanged := !config.Comment.IsNull() && !plan.Comment.Equal(prior.Comment)
	securityChanged := !config.Security.IsNull() && !plan.Security.Equal(prior.Security)

	desired := plan
	if config.Columns.IsNull() {
		// Infer fresh output columns on a query change. For comment-only
		// edits, preserve the aliases/comments of an existing imported view.
		desired.Columns = prior.OutputColumns
		if queryChanged {
			desired.Columns = types.ListNull(viewColumnType)
		}
	}
	if config.Comment.IsNull() {
		desired.Comment = prior.Comment
	}
	if config.Security.IsNull() {
		desired.Security = prior.Security
	}
	def, dg := viewDefFromModel(ctx, desired)
	resp.Diagnostics.Append(dg...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.client.UpdateView(ctx, plan.Database.ValueString(), plan.Name.ValueString(), def,
		queryChanged || columnsChanged || commentChanged, securityChanged); err != nil {
		resp.Diagnostics.AddError("Unable to update view", err.Error())
		return
	}
	r.readAppliedView(ctx, &plan, &resp.Diagnostics)
	if !resp.Diagnostics.HasError() {
		resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
	}
}

func (r *viewResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var state viewResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.client.DropView(ctx, state.Database.ValueString(), state.Name.ValueString()); err != nil {
		resp.Diagnostics.AddError("Unable to drop view", err.Error())
	}
}

func (r *viewResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	db, name, ok := strings.Cut(req.ID, ".")
	if !ok || !validViewName(db) || !validViewName(name) {
		resp.Diagnostics.AddError("Invalid view import ID", "Use database.name.")
		return
	}

	view, err := r.client.GetView(ctx, db, name)
	if err != nil {
		resp.Diagnostics.AddError("Unable to import view", err.Error())
		return
	}
	if view == nil {
		resp.Diagnostics.AddError("View not found", fmt.Sprintf("No logical view %q in database %q.", name, db))
		return
	}

	state := viewResourceModel{
		Database: types.StringValue(db), Name: types.StringValue(name), Query: types.StringValue(view.Query),
	}
	// Include aliases in imported configuration, even if StarRocks originally
	// inferred them. SHOW CREATE doesn't distinguish the two forms.
	var dg diag.Diagnostics
	state.Columns, dg = viewColumnsFromRemote(ctx, view.Columns, false)
	resp.Diagnostics.Append(dg...)
	resp.Diagnostics.Append(setObservedView(ctx, &state, view)...)
	if !resp.Diagnostics.HasError() {
		resp.Diagnostics.Append(resp.State.Set(ctx, &state)...)
	}
}

func (r *viewResource) readAppliedView(ctx context.Context, state *viewResourceModel, diagnostics *diag.Diagnostics) {
	view, err := r.client.GetView(ctx, state.Database.ValueString(), state.Name.ValueString())
	if err != nil {
		diagnostics.AddError("Unable to read view after applying changes", err.Error())
		return
	}
	if view == nil {
		diagnostics.AddError("View not found after applying changes", "The expected logical view was not found in StarRocks.")
		return
	}
	diagnostics.Append(setObservedView(ctx, state, view)...)
}

func viewDefFromModel(ctx context.Context, m viewResourceModel) (client.ViewDef, diag.Diagnostics) {
	d := client.ViewDef{Query: m.Query.ValueString(), Comment: m.Comment.ValueString(), Security: m.Security.ValueString()}
	var diags diag.Diagnostics
	if !m.Columns.IsNull() && !m.Columns.IsUnknown() {
		var columns []viewColumnModel
		diags.Append(m.Columns.ElementsAs(ctx, &columns, false)...)
		for i, col := range columns {
			if strings.TrimSpace(col.Name.ValueString()) == "" || strings.ContainsRune(col.Name.ValueString(), 0) {
				diags.AddAttributeError(path.Root("columns").AtListIndex(i).AtName("name"), "Invalid column alias", "Use a non-empty column name without NUL characters.")
			}
			d.Columns = append(d.Columns, client.ViewColumn{Name: col.Name.ValueString(), Comment: col.Comment.ValueString()})
		}
	}
	return d, diags
}

func setObservedView(ctx context.Context, m *viewResourceModel, view *client.ViewDef) diag.Diagnostics {
	value, diags := viewColumnsFromRemote(ctx, view.Columns, true)
	m.OutputColumns = value
	m.Comment = types.StringValue(view.Comment)
	m.Security = types.StringValue(view.Security)
	m.CreateStatement = types.StringValue(view.CreateStatement)

	if !m.Columns.IsNull() {
		var configured []viewColumnModel
		diags.Append(m.Columns.ElementsAs(ctx, &configured, false)...)
		if diags.HasError() {
			return diags
		}
		// A missing per-column comment and an empty string render the
		// same way. Preserve the configured representation when possible.
		same := len(configured) == len(view.Columns)
		if same {
			for i, col := range view.Columns {
				if configured[i].Name.ValueString() != col.Name || configured[i].Comment.ValueString() != col.Comment {
					same = false
					break
				}
			}
		}
		if !same {
			columns, dg := viewColumnsFromRemote(ctx, view.Columns, false)
			diags.Append(dg...)
			m.Columns = columns
		}
	}
	return diags
}

func viewColumnsFromRemote(ctx context.Context, remote []client.ViewColumn, includeEmptyComment bool) (types.List, diag.Diagnostics) {
	if !includeEmptyComment && len(remote) == 0 {
		return types.ListNull(viewColumnType), nil
	}
	columns := make([]viewColumnModel, 0, len(remote))
	for _, col := range remote {
		comment := types.StringNull()
		if includeEmptyComment || col.Comment != "" {
			comment = types.StringValue(col.Comment)
		}
		columns = append(columns, viewColumnModel{Name: types.StringValue(col.Name), Comment: comment})
	}
	return types.ListValueFrom(ctx, viewColumnType, columns)
}
