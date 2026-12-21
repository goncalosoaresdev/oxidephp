use std::ffi::{c_char, c_int, c_void};

pub const RUNTIME_AFTER_CONTINUE: c_int = 0;
pub const RUNTIME_AFTER_GC: c_int = 1;
pub const RUNTIME_AFTER_RECYCLE: c_int = 2;

pub const RUNTIME_EVENT_SHUTDOWN: c_int = 0;
pub const RUNTIME_EVENT_REQUEST: c_int = 1;
pub const RUNTIME_EVENT_IO_DONE: c_int = 2;

pub const RUNTIME_IO_KIND_SLEEP: c_int = 1;
pub const RUNTIME_IO_KIND_HTTP: c_int = 2;
pub const RUNTIME_IO_KIND_REDIS: c_int = 3;

pub const RUNTIME_AMQP_ACK: c_int = 0;
pub const RUNTIME_AMQP_NACK: c_int = 1;
pub const RUNTIME_AMQP_REQUEUE: c_int = 2;
pub const RUNTIME_AMQP_REJECT: c_int = 3;
pub const RUNTIME_AMQP_REJECT_REQUEUE: c_int = 4;
pub const RUNTIME_AMQP_ERROR: c_int = 5;
pub const RUNTIME_AMQP_TIMEOUT: c_int = 6;

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RuntimeHeader {
    pub name: *const c_char,
    pub name_len: usize,
    pub value: *const c_char,
    pub value_len: usize,
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RuntimeCAmqpDelivery {
    pub queue: *const c_char,
    pub queue_len: usize,
    pub consumer_tag: *const c_char,
    pub consumer_tag_len: usize,
    pub delivery_tag: u64,
    pub redelivered: c_int,
    pub exchange: *const c_char,
    pub exchange_len: usize,
    pub routing_key: *const c_char,
    pub routing_key_len: usize,
    pub body: *const u8,
    pub body_len: usize,
    pub headers: *const RuntimeHeader,
    pub headers_len: usize,

    pub content_type: *const c_char,
    pub content_type_len: usize,
    pub content_encoding: *const c_char,
    pub content_encoding_len: usize,
    pub correlation_id: *const c_char,
    pub correlation_id_len: usize,
    pub reply_to: *const c_char,
    pub reply_to_len: usize,
    pub message_id: *const c_char,
    pub message_id_len: usize,
    pub message_type: *const c_char,
    pub message_type_len: usize,
    pub app_id: *const c_char,
    pub app_id_len: usize,
    pub user_id: *const c_char,
    pub user_id_len: usize,
    pub expiration: *const c_char,
    pub expiration_len: usize,
    pub timestamp: u64,
    pub priority: u8,
    pub delivery_mode: u8,
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RuntimeCAmqpPublish {
    pub exchange: *const c_char,
    pub exchange_len: usize,
    pub routing_key: *const c_char,
    pub routing_key_len: usize,
    pub body: *const u8,
    pub body_len: usize,
    pub headers: *const RuntimeHeader,
    pub headers_len: usize,

    pub content_type: *const c_char,
    pub content_type_len: usize,
    pub content_encoding: *const c_char,
    pub content_encoding_len: usize,
    pub correlation_id: *const c_char,
    pub correlation_id_len: usize,
    pub reply_to: *const c_char,
    pub reply_to_len: usize,
    pub message_id: *const c_char,
    pub message_id_len: usize,
    pub message_type: *const c_char,
    pub message_type_len: usize,
    pub app_id: *const c_char,
    pub app_id_len: usize,
    pub user_id: *const c_char,
    pub user_id_len: usize,
    pub expiration: *const c_char,
    pub expiration_len: usize,
    pub timestamp: u64,
    pub priority: u8,
    pub delivery_mode: u8,
    pub mandatory: c_int,
    pub confirm: c_int,
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RuntimeUploadedFile {
    pub field_name: *const c_char,
    pub field_name_len: usize,
    pub filename: *const c_char,
    pub filename_len: usize,
    pub mime_type: *const c_char,
    pub mime_type_len: usize,
    pub tmp_path: *const c_char,
    pub tmp_path_len: usize,
    pub size: usize,
    pub error: c_int,
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RuntimeEvent {
    pub event_type: c_int,
    pub id: u64,
    pub io_kind: c_int,
    pub io_ok: c_int,
    pub http_status: u16,
    pub http_headers: *const RuntimeHeader,
    pub http_headers_len: usize,
    pub io_body: *const u8,
    pub io_body_len: usize,
    pub io_error: *const c_char,
    pub io_error_len: usize,
}

#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct RuntimeCRequest {
    pub method: *const c_char,
    pub method_len: usize,
    pub uri: *const c_char,
    pub uri_len: usize,
    pub path: *const c_char,
    pub path_len: usize,
    pub query: *const c_char,
    pub query_len: usize,
    pub body: *const c_char,
    pub body_len: usize,
    pub remote_addr: *const c_char,
    pub remote_addr_len: usize,
    pub headers: *const RuntimeHeader,
    pub headers_len: usize,

    pub server_vars: *const RuntimeHeader,
    pub server_vars_len: usize,
    pub query_params: *const RuntimeHeader,
    pub query_params_len: usize,
    pub cookies: *const RuntimeHeader,
    pub cookies_len: usize,
    pub post_params: *const RuntimeHeader,
    pub post_params_len: usize,
    pub uploaded_files: *const RuntimeUploadedFile,
    pub uploaded_files_len: usize,
}

#[repr(C)]
pub struct RuntimeRustCallbacks {
    pub next_request: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            needs_laravel_hydration: c_int,
            out_req: *mut RuntimeCRequest,
        ) -> c_int,
    >,
    pub send_response: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            status: u16,
            headers: *const RuntimeHeader,
            headers_len: usize,
            body: *const u8,
            body_len: usize,
        ),
    >,
    pub start_stream: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            status: u16,
            headers: *const RuntimeHeader,
            headers_len: usize,
        ) -> c_int,
    >,
    pub send_chunk: Option<
        unsafe extern "C" fn(rust_ctx: *mut c_void, chunk: *const u8, chunk_len: usize) -> c_int,
    >,
    pub finish_stream: Option<unsafe extern "C" fn(rust_ctx: *mut c_void)>,
    pub after_request:
        Option<unsafe extern "C" fn(rust_ctx: *mut c_void, memory_bytes: usize) -> c_int>,
    pub log_message: Option<
        unsafe extern "C" fn(rust_ctx: *mut c_void, message: *const c_char, len: usize),
    >,

    pub poll_event: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            active_fibers: u32,
            max_fibers: u32,
            needs_laravel_hydration: c_int,
            out_event: *mut RuntimeEvent,
            out_req: *mut RuntimeCRequest,
        ) -> c_int,
    >,
    pub finish_request: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            req_id: u64,
            status: u16,
            headers: *const RuntimeHeader,
            headers_len: usize,
            body: *const u8,
            body_len: usize,
            memory_bytes: usize,
        ) -> c_int,
    >,
    pub submit_sleep: Option<unsafe extern "C" fn(rust_ctx: *mut c_void, delay_ms: u64) -> u64>,
    pub submit_http: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            method: *const c_char,
            method_len: usize,
            url: *const c_char,
            url_len: usize,
            headers: *const RuntimeHeader,
            headers_len: usize,
            body: *const u8,
            body_len: usize,
        ) -> u64,
    >,
    pub submit_redis: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            url: *const c_char,
            url_len: usize,
            args: *const RuntimeHeader,
            args_len: usize,
        ) -> u64,
    >,

    pub next_amqp_delivery: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            out_delivery: *mut RuntimeCAmqpDelivery,
        ) -> c_int,
    >,
    pub finish_amqp_delivery: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            outcome: c_int,
            error_msg: *const c_char,
            error_len: usize,
        ),
    >,
    pub publish_amqp: Option<
        unsafe extern "C" fn(
            rust_ctx: *mut c_void,
            req: *const RuntimeCAmqpPublish,
            err_buf: *mut c_char,
            err_buf_cap: usize,
            out_err_len: *mut usize,
        ) -> c_int,
    >,
}

#[repr(C)]
#[derive(Debug, Copy, Clone, Default)]
pub struct RuntimeWorkerOptions {
    pub request_timeout_secs: u64,
    pub expose_errors: c_int,
}

extern "C" {
    pub fn runtime_php_version() -> *const c_char;
    pub fn runtime_php_init(expected_threads: c_int, ini_entries: *const c_char) -> c_int;
    pub fn runtime_php_shutdown();
    pub fn runtime_php_run_worker(
        script_path: *const c_char,
        rust_ctx: *mut c_void,
        callbacks: *const RuntimeRustCallbacks,
        options: *const RuntimeWorkerOptions,
    ) -> c_int;
}
