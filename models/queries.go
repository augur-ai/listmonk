package models

import "github.com/jmoiron/sqlx"

// Queries contains all prepared SQL queries.
type Queries struct {
	GetDashboardCharts *sqlx.Stmt `query:"get-dashboard-charts"`
	GetDashboardCounts *sqlx.Stmt `query:"get-dashboard-counts"`

	SubscriptionLists       *sqlx.Stmt `query:"subscription-lists"`
	DoubleOptinLists        *sqlx.Stmt `query:"double-optin-lists"`
	ListsForCampaignUUID    *sqlx.Stmt `query:"lists-for-campaign-uuid"`
	ClearSubscriberHistory  *sqlx.Stmt `query:"clear-subscriber-history"`
	ExportSubscriberHistory *sqlx.Stmt `query:"export-subscriber-history"`
	GetSubscriberActivity   *sqlx.Stmt `query:"get-subscriber-activity"`

	CreateList                   *sqlx.Stmt `query:"create-list"`
	QueryLists                   string     `query:"query-lists"`
	GetLists                     *sqlx.Stmt `query:"get-lists"`
	GetListsByOptin              *sqlx.Stmt `query:"get-lists-by-optin"`
	GetListTypes                 *sqlx.Stmt `query:"get-list-types"`
	UpdateList                   *sqlx.Stmt `query:"update-list"`
	UpdateListsDate              *sqlx.Stmt `query:"update-lists-date"`
	DeleteLists                  *sqlx.Stmt `query:"delete-lists"`
	PendingListMembershipCleanup *sqlx.Stmt `query:"pending-list-membership-cleanup"`

	CreateCampaign        *sqlx.Stmt `query:"create-campaign"`
	QueryCampaigns        string     `query:"query-campaigns"`
	GetCampaign           *sqlx.Stmt `query:"get-campaign"`
	GetCampaignForPreview *sqlx.Stmt `query:"get-campaign-for-preview"`
	GetCampaignStats      *sqlx.Stmt `query:"get-campaign-stats"`
	GetCampaignStatus     *sqlx.Stmt `query:"get-campaign-status"`
	GetArchivedCampaigns  *sqlx.Stmt `query:"get-archived-campaigns"`
	CampaignHasLists      *sqlx.Stmt `query:"campaign-has-lists"`

	// These two queries are read as strings and based on settings.individual_tracking=on/off,
	// are interpolated and copied to view and click counts. Same query, different tables.
	GetCampaignAnalyticsCounts string     `query:"get-campaign-analytics-counts"`
	GetCampaignViewCounts      *sqlx.Stmt `query:"get-campaign-view-counts"`
	GetCampaignClickCounts     *sqlx.Stmt `query:"get-campaign-click-counts"`
	GetCampaignLinkCounts      *sqlx.Stmt `query:"get-campaign-link-counts"`
	GetCampaignBounceCounts    *sqlx.Stmt `query:"get-campaign-bounce-counts"`
	DeleteCampaignViews        *sqlx.Stmt `query:"delete-campaign-views"`
	DeleteCampaignLinkClicks   *sqlx.Stmt `query:"delete-campaign-link-clicks"`
	ExportCampaignViews        *sqlx.Stmt `query:"export-campaign-views"`
	ExportCampaignLinkClicks   *sqlx.Stmt `query:"export-campaign-link-clicks"`

	NextCampaigns             *sqlx.Stmt `query:"next-campaigns"`
	GetRunningCampaign        *sqlx.Stmt `query:"get-running-campaign"`
	GetCampaignAudienceLists  *sqlx.Stmt `query:"get-campaign-audience-lists"`
	StartCampaignAudience     *sqlx.Stmt `query:"start-campaign-audience"`
	RecordCampaignProgress    *sqlx.Stmt `query:"record-campaign-progress"`
	AdvanceCampaignCheckpoint *sqlx.Stmt `query:"advance-campaign-checkpoint"`
	UpdateCampaign            *sqlx.Stmt `query:"update-campaign"`
	UpdateCampaignStatus      *sqlx.Stmt `query:"update-campaign-status"`
	UpdateCampaignCounts      *sqlx.Stmt `query:"update-campaign-counts"`
	UpdateCampaignArchive     *sqlx.Stmt `query:"update-campaign-archive"`
	RegisterCampaignView      *sqlx.Stmt `query:"register-campaign-view"`
	DeleteCampaign            *sqlx.Stmt `query:"delete-campaign"`
	DeleteCampaigns           *sqlx.Stmt `query:"delete-campaigns"`

	InsertMedia *sqlx.Stmt `query:"insert-media"`
	GetMedia    *sqlx.Stmt `query:"get-media"`
	QueryMedia  *sqlx.Stmt `query:"query-media"`
	DeleteMedia *sqlx.Stmt `query:"delete-media"`

	CreateTemplate     *sqlx.Stmt `query:"create-template"`
	GetTemplates       *sqlx.Stmt `query:"get-templates"`
	UpdateTemplate     *sqlx.Stmt `query:"update-template"`
	SetDefaultTemplate *sqlx.Stmt `query:"set-default-template"`
	DeleteTemplate     *sqlx.Stmt `query:"delete-template"`

	CreateLink        *sqlx.Stmt `query:"create-link"`
	GetLinkURL        *sqlx.Stmt `query:"get-link-url"`
	RegisterLinkClick *sqlx.Stmt `query:"register-link-click"`

	GetSettings         *sqlx.Stmt `query:"get-settings"`
	UpdateSettings      *sqlx.Stmt `query:"update-settings"`
	UpdateSettingsByKey *sqlx.Stmt `query:"update-settings-by-key"`

	// GetStats *sqlx.Stmt `query:"get-stats"`
	RecordBounce              *sqlx.Stmt `query:"record-bounce"`
	QueryBounces              string     `query:"query-bounces"`
	GetBouncedSubscriberIDs   *sqlx.Stmt `query:"get-bounced-subscriber-ids"`
	DeleteBounces             *sqlx.Stmt `query:"delete-bounces"`
	DeleteBouncesBySubscriber *sqlx.Stmt `query:"delete-bounces-by-subscriber"`
	GetDBInfo                 string     `query:"get-db-info"`

	CreateUser         *sqlx.Stmt `query:"create-user"`
	UpdateUser         *sqlx.Stmt `query:"update-user"`
	UpdateUserProfile  *sqlx.Stmt `query:"update-user-profile"`
	UpdateUserLogin    *sqlx.Stmt `query:"update-user-login"`
	SetUserTwoFA       *sqlx.Stmt `query:"set-user-twofa"`
	DeleteUsers        *sqlx.Stmt `query:"delete-users"`
	GetUsers           *sqlx.Stmt `query:"get-users"`
	GetUser            *sqlx.Stmt `query:"get-user"`
	GetAPITokens       *sqlx.Stmt `query:"get-api-tokens"`
	LoginUser          *sqlx.Stmt `query:"login-user"`
	DeleteUserSessions *sqlx.Stmt `query:"delete-user-sessions"`

	CreateRole            *sqlx.Stmt `query:"create-role"`
	GetUserRoles          *sqlx.Stmt `query:"get-user-roles"`
	GetListRoles          *sqlx.Stmt `query:"get-list-roles"`
	UpdateRole            *sqlx.Stmt `query:"update-role"`
	DeleteRole            *sqlx.Stmt `query:"delete-role"`
	UpsertListPermissions *sqlx.Stmt `query:"upsert-list-permissions"`
	DeleteListPermission  *sqlx.Stmt `query:"delete-list-permission"`
}
