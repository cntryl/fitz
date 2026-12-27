//! Integration tests for the admin REST API.

mod admin_api {
    mod activity;
    mod auth_startup;
    mod common;
    mod domain_inventory;
    mod domain_inventory_kv;
    mod encoded_path;
    mod failpoints;
    mod family_troubleshooting;
    mod fixed_page_names;
    mod list_paging;
    mod metrics_primary;
    mod openapi;
    mod openapi_answers;
    mod openapi_errors;
    mod queue_resource_actions;
    mod schedule_run_now_contract;
    mod stream_metrics_contract;
    mod stream_notice_metrics;
    mod topology_sessions;
    mod typed_admin_errors;
}
