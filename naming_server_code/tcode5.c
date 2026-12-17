#include <signal.h>
#include "headers.h"

int pick_server(const TreeNode* node);
int pick_primary(const TreeNode* node);
int pick_read_server(const TreeNode* node);
char* get_current_time();
static void invalidate_node_refs(TreeNode* node);

NamingServer *nm;
LRUCache* cache;

typedef struct {
    char* path;
    int depth;
} PathDepth;

int fd_log;

// --------------------------------------------------------------------------------
// The directory tree
// --------------------------------------------------------------------------------

int calculate_path_depth(const char* path) {
    if (!path) return 0;
    if (strcmp(path, "/") == 0) return 0;
   
    int depth = 0;
    for (const char* p = path; *p; p++) {
        if (*p == '/') depth++;
    }
    return depth;
}

int compare_paths(const void* a, const void* b) {
    const PathDepth* path_a = (const PathDepth*)a;
    const PathDepth* path_b = (const PathDepth*)b;
    // Sort by depth in descending order (deeper paths first)
    return path_b->depth - path_a->depth;
}

TreeNode* create_tree_node(const char* name, int is_directory) {
    TreeNode* node = (TreeNode*)malloc(sizeof(TreeNode));
    strncpy(node->name, name, MAX_FILENAME_LENGTH - 1);
    node->name[MAX_FILENAME_LENGTH - 1] = '\0';
    node->is_directory = is_directory;
    node->parent = NULL;
    node->max_children = MAX_CHILDREN;
    node->children = (TreeNode**)malloc(sizeof(TreeNode*) * node->max_children);
    node->child_count = 0;
    node->storage_servers = (pair*)malloc(sizeof(pair) * MAX_STORAGE_SERVERS);
    node->server_count = 0;
    node->is_written_to = 0;
    node->only_read = false;
    node->last_modified = time(NULL);
    return node;
}

void add_child_node(TreeNode* parent, TreeNode* child) {
    if (parent->child_count < parent->max_children) {
        parent->children[parent->child_count++] = child;
        child->parent = parent;
    }
}

void parse_path_components(const char* path, char** components, int* count) {
    char* path_copy = strdup(path);
    char* token = strtok(path_copy, "/");
    *count = 0;
   
    while (token != NULL && *count < MAX_PATH_LENGTH) {
        components[*count] = strdup(token);
        (*count)++;
        token = strtok(NULL, "/");
    }
   
    free(path_copy);
}

static TreeNode* walk_tree(TreeNode* root, const char* path) {
    if (strcmp(path, "/") == 0) return NULL;

    char* components[MAX_PATH_LENGTH];
    int component_count;
    parse_path_components(path, components, &component_count);
   
    TreeNode* current = root;
    for (int i = 0; i < component_count; i++) {
        int found = 0;
        for (int j = 0; j < current->child_count; j++) {
            if(current->children[j] == NULL) continue;
            // fprintf(stderr, "%s\n", current->children[j]->name);
            if (strcmp(current->children[j]->name, components[i]) == 0) {
                current = current->children[j];
                // fprintf(stderr, "hello\n");
                found = 1;
                break;
            }
        }

        if (!found) {
            // Clean up components
            for (int k = 0; k < component_count; k++) {
                free(components[k]);
            }
            return NULL;
        }
    }
    // Clean up components
    for (int i = 0; i < component_count; i++) {
        free(components[i]);
    }
    return current;
}

TreeNode* find_node(TreeNode* root, const char* path) {
    if (cache == NULL || root != nm->root || strlen(path) >= MAX_PATH_LENGTH) {
        return walk_tree(root, path);
    }
    unsigned long generation;
    TreeNode* node = lru_cache_get(cache, path, &generation);
    if (node != NULL) {
        return node;
    }
    node = walk_tree(root, path);
    if (node != NULL) lru_cache_put(cache, path, node, generation);
    return node;
}

void add_server_to_node(TreeNode* node, const int server_id, int for_backup, int sid_of_backup){
    for (int i = 0; i < node->server_count; i++) {
        if (node->storage_servers[i].sid == server_id) {
            // printf("%s ", get_node_path(node));
            // printf("Already registered\n");
            return;  // Server already registered for this node
        }
    }
    if (node->server_count < MAX_STORAGE_SERVERS) {
        node->storage_servers[node->server_count].sid = server_id;
        node->storage_servers[node->server_count].for_backup = for_backup;
        node->storage_servers[node->server_count].sid_of_backup = sid_of_backup;
       
        node->server_count++;
    }
   
}

void cleanup_empty_subtree(TreeNode* node) {
    if (!node) return;
   
    // First recursively clean up all children
    if (node->is_directory && node->children) {
        for (int i = node->child_count - 1; i >= 0; i--) {
            cleanup_empty_subtree(node->children[i]);
        }
    }
   
    // Remove it only if no server holds it and nothing is left underneath
    if(node->server_count == 0 && node->child_count == 0){
        if (node->parent) {
            // Find and remove this node from parent's children array
            for (int i = 0; i < node->parent->child_count; i++) {
                if (node->parent->children[i] == node) {
                    // Shift remaining children left
                    for (int j = i; j < node->parent->child_count - 1; j++) {
                        node->parent->children[j] = node->parent->children[j + 1];
                    }
                    node->parent->child_count--;
                    break;
                }
            }
        }
       
        invalidate_node_refs(node);
        lru_cache_clear(cache);

        // Free memory
        if (node->children) {
            free(node->children);
        }
        if (node->storage_servers) {
            free(node->storage_servers);
        }
        free(node);
    }
}

void cleanup_empty_subtree2(TreeNode* node) {
    if (!node) return;
   
    // First recursively clean up all children
    if (node->is_directory && node->children) {
        for (int i = node->child_count - 1; i >= 0; i--) {
            cleanup_empty_subtree2(node->children[i]);
        }
    }
   
    //iss function mein sab udana isliye >= 0
    if(node->server_count >= 0){
        if (node->parent) {
            // Find and remove this node from parent's children array
            for (int i = 0; i < node->parent->child_count; i++) {
                if (node->parent->children[i] == node) {
                    // Shift remaining children left
                    for (int j = i; j < node->parent->child_count - 1; j++) {
                        node->parent->children[j] = node->parent->children[j + 1];
                    }
                    i --;
                    node->parent->child_count--;
                    break;
                }
            }
        }
       
        invalidate_node_refs(node);
        lru_cache_clear(cache);

        // Free memory
        if (node->children) {
            free(node->children);
        }
        if (node->storage_servers) {
            free(node->storage_servers);
        }
        free(node);
    }
}

void remove_server_from_node(TreeNode* node, const int server_id) {
    for (int i = 0; i < node->server_count; i++) {
        if (node->storage_servers[i].sid == server_id) {
            // close the gap: every entry below server_count must stay valid
            for (int j = i + 1; j < node->server_count; j++) {
                node->storage_servers[j - 1] = node->storage_servers[j];
            }
            node->server_count--;
            return;
        }
    }
}

static int server_is_live(int sid) {
    return sid >= 1 && sid <= MAX_STORAGE_SERVERS &&
           nm->storage_servers[sid - 1] != NULL && nm->storage_servers[sid - 1]->active == 1;
}

int pick_server(const TreeNode* node) {
    int replica = -1;
    for (int i = 0; i < node->server_count; i++) {
        if (!server_is_live(node->storage_servers[i].sid)) continue;
        if (node->storage_servers[i].for_backup == 0) return i;
        if (replica < 0) replica = i;
    }
    return replica;
}

int pick_primary(const TreeNode* node) {
    int i = pick_server(node);
    return (i >= 0 && node->storage_servers[i].for_backup == 0) ? i : -1;
}

static int has_primary(const TreeNode* node) {
    for (int i = 0; i < node->server_count; i++) {
        if (node->storage_servers[i].for_backup == 0) return 1;
    }
    return 0;
}

char* get_node_path(TreeNode* node) {
    char* path = (char*)malloc(MAX_PATH_LENGTH);
    path[0] = '\0';
   
    TreeNode* current = node;
    char** components = (char**)malloc(sizeof(char*) * MAX_PATH_LENGTH);
    int count = 0;
   
    while (current->parent != NULL) {
        components[count++] = current->name;
        current = current->parent;
    }
   
    strcat(path, "/");
    for (int i = count - 1; i >= 0; i--) {
        strcat(path, components[i]);
        if (i > 0) strcat(path, "/");
    }
   
    free(components);
    return path;
}

void delete_node(TreeNode* node){
    if(!node || !node->parent){
        fprintf(stderr, "Node is null or has no parent, cannot delete.\n");
        return;
    }

    TreeNode* parent = node->parent;
    int index_to_remove = -1;

    for(int i = 0; i < parent->child_count; i++){
        if(strcmp(parent->children[i]->name, node->name) == 0){
            index_to_remove = i;
            break;
        }
    }

    if(index_to_remove == -1){
        fprintf(stderr, "Node not found in parent's children array.\n");
        return;
    }

    for(int i = index_to_remove; i < parent->child_count - 1; i++){
        parent->children[i] = parent->children[i + 1];
    }
    parent->child_count--;
    parent->children[parent->child_count] = NULL;
    invalidate_node_refs(node);
    lru_cache_clear(cache);

    free_tree_node(node);
}

void free_tree_node(TreeNode *node) {
    free(node);
}

void add_server_to_subtree(TreeNode* node, int server_id, int for_backup, int sid_of_backup){
    if (!node) return;

    add_server_to_node(node, server_id, for_backup, sid_of_backup);

    if (node->is_directory && node->children) {
        for (int i = 0; i < node->child_count; i++) {
            add_server_to_subtree(node->children[i], server_id, for_backup, sid_of_backup);
        }
    }
}

TreeNode* traverse_and_find_insertion_point(TreeNode* root, const char* path, char** remaining_path) {
    if (!root || !path || !remaining_path) return NULL;

    int is_dir = 0;
    if(path[0] != '\0' && path[strlen(path) - 1] == '/') is_dir = 1;

    char* components[MAX_PATH_LENGTH];
    int component_count = 0;
    parse_path_components(path, components, &component_count);

    TreeNode* current = root;
    int i;

    // Traverse as far as the path matches the existing tree structure
    for (i = 0; i < component_count; i++) {
        int found = 0;

        for (int j = 0; j < current->child_count; j++) {
            if (strcmp(current->children[j]->name, components[i]) == 0) {
                current = current->children[j];
                found = 1;
                break;
            }
        }

        if (!found) break; // Path diverges here
    }

    size_t remaining_len = 0;
    *remaining_path = (char*)malloc(MAX_PATH_LENGTH);
    (*remaining_path)[0] = '\0';

    for (int k = i; k < component_count; k++) {
        strcat(*remaining_path, components[k]);
        if (k < component_count - 1) strcat(*remaining_path, "/");
    }

    if(is_dir) strcat(*remaining_path, "/");

    for(int k = 0; k < component_count; k++){
        free(components[k]);
    }

    return current; // Return the node where new children need to be inserted
}

void add_remaining_path_to_tree(TreeNode** parent1, const char* remaining_path, TreeNode **first_child) {
    if(!parent1) return;
    TreeNode *parent = *parent1;
    if (!parent || !remaining_path || remaining_path[0] == '\0') return;

    char* components[MAX_PATH_LENGTH];
    int component_count = 0;
    parse_path_components(remaining_path, components, &component_count);

    TreeNode* current = parent;

    // Check if the path ends with a trailing slash
    int last_is_directory = (remaining_path[strlen(remaining_path) - 1] == '/');

    // Create nodes for each component and add them as children
    int count = 0;
    for (int i = 0; i < component_count; i++) {
        int is_directory = (i < component_count - 1) || last_is_directory; // All but last are directories, last depends on the slash
        count ++;
        TreeNode* new_node = create_tree_node(components[i], is_directory);
        add_child_node(current, new_node);

        if(count == 1) {
            *first_child = new_node;
        }
        current = new_node;
    }

    for (int i = 0; i < component_count; i++) {
        free(components[i]);
    }
}

void* monitor_heartbeats(void *arg) {
    (void) arg;
    while (1) {
        sleep(HEARTBEAT_INTERVAL);
        pthread_mutex_lock(&nm->lock);
        time_t now = time(NULL);
        for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
            StorageServer* ss = nm->storage_servers[i];
            if (ss == NULL || ss->active != 1) continue;
            if (now - ss->last_heartbeat > HEARTBEAT_TIMEOUT) {
                fprintf(stderr, "storage server %d silent for %ld s, disconnecting\n",
                        ss->id, (long)(now - ss->last_heartbeat));
                shutdown(ss->sock, SHUT_RDWR);
            }
        }
        pthread_mutex_unlock(&nm->lock);
    }
    return NULL;
}

void initialize_naming_server() {
    nm = (NamingServer *) malloc(sizeof(NamingServer));
    nm->storage_server_count = 0;
    nm->client_count = 0;

    pthread_mutex_init(&nm->lock, NULL);
   
    //********************************* */
    pthread_mutex_init(&nm->replication_lock, NULL);
    nm->root = create_tree_node("/", 1);
    memset(nm->storage_servers, 0, sizeof(nm->storage_servers));
    for(int i = 0; i < MAX_STORAGE_SERVERS; i ++) {
        nm->storage_servers[i] = NULL;
    }

    memset(nm->clients_in_queue, 0, sizeof(nm->clients_in_queue));
    for(int i = 0; i < MAX_CLIENTS; i ++) {
        nm->clients_in_queue[i] = NULL;
    }

    cache = lru_cache_create(128);
}

char* get_local_ip() {
    struct ifaddrs *ifaddr, *ifa;
    static char ip[INET_ADDRSTRLEN];
    int found = 0;

    // Get list of interfaces
    if (getifaddrs(&ifaddr) == -1) {
        perror("getifaddrs");
        return NULL;
    }

    // Iterate through interfaces
    for (ifa = ifaddr; ifa != NULL; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr == NULL)
            continue;

        // Only interested in IPv4 addresses
        if (ifa->ifa_addr->sa_family == AF_INET) {
            struct sockaddr_in *addr = (struct sockaddr_in *)ifa->ifa_addr;
           
            // Skip loopback interface
            if (strcmp(ifa->ifa_name, "lo") == 0)
                continue;

            // Convert IP to string
            inet_ntop(AF_INET, &(addr->sin_addr), ip, INET_ADDRSTRLEN);
           
            // Skip local and link-local addresses
            if (strncmp(ip, "127.", 4) != 0 && strncmp(ip, "169.254.", 8) != 0) {
                found = 1;
                break;
            }
        }
    }
    freeifaddrs(ifaddr);
    return found ? ip : NULL;
}

char* get_current_time() {
    static char time_str[9]; // "HH:MM:SS\0"
    time_t now;
    struct tm *tm_now;

    time(&now);
    tm_now = localtime(&now);
   
    strftime(time_str, sizeof(time_str), "%H:%M:%S", tm_now);
   
    return time_str;
}

int create_socket_to_send_to(const char* ip_address, int port) {
    // Create socket
    int client_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (client_socket < 0) {
        perror("Socket creation failed");
        return -1;
    }

    // Initialize server address structure
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(port);

    // Convert IP address from string to binary form
    if (inet_pton(AF_INET, ip_address, &server_addr.sin_addr) <= 0) {
        perror("Invalid address / Address not supported");
        close(client_socket);
        return -1;
    }

    // Connect to server
    if (connect(client_socket, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("Connection failed");
        close(client_socket);
        return -1;
    }

    return client_socket;
}

// ---------------------------------------------------------------------------
// Everything below runs on connection threads. Any code that reads or changes the tree,
// the server list or the request tables does so while holding nm->lock.
// ---------------------------------------------------------------------------

static pthread_mutex_t send_lock = PTHREAD_MUTEX_INITIALIZER;   // one writer per message

static int send_all(int sock, const char* buf, size_t len) {
    while (len > 0) {
        int n = send(sock, buf, (int)len, MSG_NOSIGNAL);
        if (n <= 0) return -1;
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

// A message is a 4-byte length and its text. The two writes and a whole message from
// another thread must not interleave, so they happen under send_lock.
int send_message(int socket, json_object* msg) {
    const char* json_str = json_object_to_json_string(msg);
    uint32_t length = (uint32_t)strlen(json_str);
    uint32_t network_length = htonl(length);

    pthread_mutex_lock(&send_lock);
    int rc = (send_all(socket, (const char*)&network_length, sizeof(network_length)) == 0 &&
              send_all(socket, json_str, length) == 0) ? 0 : -1;
    pthread_mutex_unlock(&send_lock);
    return rc;
}

static int recv_all(int sock, char* buf, size_t len) {
    while (len > 0) {
        int n = recv(sock, buf, (int)len, 0);
        if (n <= 0) return -1;
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

#define MAX_MESSAGE_BYTES (64u * 1024u * 1024u)

json_object* receive_request(int socket) {
    uint32_t length;
    if (recv_all(socket, (char*)&length, sizeof(length)) != 0) return NULL;
    length = ntohl(length);
    if (length > MAX_MESSAGE_BYTES) return NULL;

    char* buffer = (char*)malloc((size_t)length + 1);
    if (buffer == NULL) return NULL;
    if (recv_all(socket, buffer, length) != 0) {
        free(buffer);
        return NULL;
    }
    buffer[length] = '\0';

    // the log line is the time, ": ", the message and a newline
    size_t log_size = (size_t)length + 32;
    char* log_string = (char*)malloc(log_size);
    if (log_string != NULL) {
        int n = snprintf(log_string, log_size, "%s: %s\n", get_current_time(), buffer);
        if (n > 0) {
            ssize_t ignored = write(fd_log, log_string, (size_t)n);
            (void)ignored;
        }
        free(log_string);
    }

    json_object* request = json_tokener_parse(buffer);
    free(buffer);
    return request;
}

// ----- request bookkeeping ---------------------------------------------------

static void clear_request(Request* r) {
    r->reqid = -1;
    r->is_write = 0;
    r->client_associated = NULL;
    r->server_associated = NULL;
    r->corr_node = NULL;
}

// Forget a deleted node in every request table so no one writes through a dangling pointer.
static void invalidate_node_refs(TreeNode* node) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        Client* c = nm->clients_in_queue[i];
        if (c == NULL) continue;
        for (int j = 0; j < c->pending_count; j++) {
            if (c->pending_requests[j].corr_node == node) c->pending_requests[j].corr_node = NULL;
        }
    }
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        StorageServer* s = nm->storage_servers[i];
        if (s == NULL) continue;
        for (int j = 0; j < s->current_load; j++) {
            if (s->processing_requests[j].corr_node == node) s->processing_requests[j].corr_node = NULL;
        }
    }
}

static Client* client_at(int index) {
    if (index < 0 || index >= MAX_CLIENTS) return NULL;
    return nm->clients_in_queue[index];
}

// A request is identified by its client AND its id: every client counts from 1.
static int register_request(Client* cl, StorageServer* ss, int reqid, TreeNode* node, int is_write) {
    if (cl->pending_count >= 256 || ss->current_load >= 256) return -1;
    Request r;
    r.reqid = reqid;
    r.is_write = is_write;
    r.client_associated = cl;
    r.server_associated = ss;
    r.corr_node = node;
    cl->pending_requests[cl->pending_count++] = r;
    ss->processing_requests[ss->current_load++] = r;
    return 0;
}

static Request* find_pending(Client* cl, int reqid) {
    if (cl == NULL) return NULL;
    for (int i = 0; i < cl->pending_count; i++) {
        if (cl->pending_requests[i].reqid == reqid) return &cl->pending_requests[i];
    }
    return NULL;
}

static void complete_request(Client* cl, StorageServer* ss, int reqid) {
    if (ss != NULL) {
        for (int i = 0; i < ss->current_load; i++) {
            if (ss->processing_requests[i].reqid == reqid && ss->processing_requests[i].client_associated == cl) {
                for (int j = i + 1; j < ss->current_load; j++) ss->processing_requests[j - 1] = ss->processing_requests[j];
                ss->current_load--;
                clear_request(&ss->processing_requests[ss->current_load]);
                break;
            }
        }
    }
    if (cl != NULL) {
        for (int i = 0; i < cl->pending_count; i++) {
            if (cl->pending_requests[i].reqid == reqid) {
                for (int j = i + 1; j < cl->pending_count; j++) cl->pending_requests[j - 1] = cl->pending_requests[j];
                cl->pending_count--;
                clear_request(&cl->pending_requests[cl->pending_count]);
                break;
            }
        }
    }
}

// ----- paths a storage server holds ---------------------------------------------

// "/a/b/" -> "a/b" (and whether it ended in a slash)
static void normalise_path(const char* in, char* out, size_t cap, int* is_dir) {
    while (*in == '/') in++;
    snprintf(out, cap, "%s", in);
    size_t n = strlen(out);
    *is_dir = 0;
    while (n > 0 && out[n - 1] == '/') {
        out[--n] = '\0';
        *is_dir = 1;
    }
}

static int path_is_under(const char* p, const char* base) {
    size_t n = strlen(base);
    return strncmp(p, base, n) == 0 && (p[n] == '\0' || p[n] == '/');
}

static void ss_add_path(StorageServer* ss, const char* path, int is_dir) {
    char norm[MAX_PATH_LENGTH];
    int slash;
    normalise_path(path, norm, sizeof(norm), &slash);
    if (norm[0] == '\0') return;
    for (int i = 0; i < ss->path_count; i++) {
        if (strcmp(ss->accessible_paths[i], norm) == 0) return;
    }
    if (ss->path_count >= MAX_PATHS_PER_SERVER) {
        fprintf(stderr, "server %d: path table full, not tracking %s\n", ss->id, norm);
        return;
    }
    ss->accessible_paths[ss->path_count] = strdup(norm);
    ss->types[ss->path_count] = (is_dir || slash) ? 1 : 0;
    ss->path_count++;
}

static void ss_remove_paths_under(StorageServer* ss, const char* base_path) {
    char base[MAX_PATH_LENGTH];
    int slash;
    normalise_path(base_path, base, sizeof(base), &slash);
    if (base[0] == '\0') return;
    for (int i = 0; i < ss->path_count; i++) {
        char have[MAX_PATH_LENGTH];
        normalise_path(ss->accessible_paths[i], have, sizeof(have), &slash);
        if (!path_is_under(have, base)) continue;
        free(ss->accessible_paths[i]);
        for (int j = i + 1; j < ss->path_count; j++) {
            ss->accessible_paths[j - 1] = ss->accessible_paths[j];
            ss->types[j - 1] = ss->types[j];
        }
        ss->path_count--;
        ss->accessible_paths[ss->path_count] = NULL;
        i--;
    }
}

// paths changed on this server since the replicas were last brought up to date
static void queue_backup(StorageServer* ss, const char* path, int is_dir) {
    char norm[MAX_PATH_LENGTH];
    int slash;
    normalise_path(path, norm, sizeof(norm), &slash);
    if (norm[0] == '\0') return;
    for (int i = 0; i < ss->pending_backup_cnt; i++) {
        if (strcmp(ss->pending_backup_paths[i], norm) == 0) return;
    }
    if (ss->pending_backup_cnt >= MAX_PATHS_PER_SERVER) return;
    ss->pending_backup_paths[ss->pending_backup_cnt] = strdup(norm);
    ss->types_backup_paths[ss->pending_backup_cnt] = (is_dir || slash) ? 1 : 0;
    ss->pending_backup_cnt++;
}

static int live_backup_count(StorageServer* ss) {
    return (ss->backup1 && ss->backup1->active == 1) + (ss->backup2 && ss->backup2->active == 1);
}

// ----- listing ---------------------------------------------------------------------

static void build_listing(TreeNode* node, const char* parent_path, json_object* paths_array) {
    char path[MAX_PATH_LENGTH];
    snprintf(path, sizeof(path), "%s/%s", parent_path, node->name);
    char shown[MAX_PATH_LENGTH + 2];
    snprintf(shown, sizeof(shown), "%s%s", path, node->is_directory ? "/" : "");
    json_object_array_add(paths_array, json_object_new_string(shown));
    if (node->is_directory) {
        for (int i = 0; i < node->child_count; i++) build_listing(node->children[i], path, paths_array);
    }
}

// ----- choosing a server --------------------------------------------------------------

static int server_load(int sid) {
    return nm->storage_servers[sid - 1]->current_load;
}

// Load balancer for reads. A read may go to the primary or to a replica, whichever has
// the fewest requests in flight. A replica is only used while it is known to be current:
// the file has not been created, written or copied for REPLICA_FRESH_SECONDS, so the
// periodic replication has had time to bring the replica up to date. Ties are broken
// round-robin so that idle servers share the load. If the primary is down, any live
// replica is used (pick_server), because a possibly older copy beats no copy.
int pick_read_server(const TreeNode* node) {
    static unsigned int turn = 0;
    time_t now = time(NULL);
    int candidates[MAX_STORAGE_SERVERS];
    int count = 0;
    for (int i = 0; i < node->server_count; i++) {
        const pair* e = &node->storage_servers[i];
        if (!server_is_live(e->sid)) continue;
        if (e->for_backup) {
            if (node->is_written_to || e->sid_of_backup <= 0) continue;
            if (now - node->last_modified < REPLICA_FRESH_SECONDS) continue;
        }
        candidates[count++] = i;
    }
    if (count == 0) return pick_server(node);

    int lowest = INT_MAX;
    for (int k = 0; k < count; k++) {
        int load = server_load(node->storage_servers[candidates[k]].sid);
        if (load < lowest) lowest = load;
    }
    int tied[MAX_STORAGE_SERVERS];
    int ties = 0;
    for (int k = 0; k < count; k++) {
        if (server_load(node->storage_servers[candidates[k]].sid) == lowest) tied[ties++] = candidates[k];
    }
    int chosen = tied[turn++ % (unsigned int)ties];
    fprintf(stderr, "balancer: %d candidate(s), server %d chosen (load %d)\n",
            count, node->storage_servers[chosen].sid, lowest);
    return chosen;
}

// Where a new file goes: the least loaded live server that owns the deepest existing
// directory on its path; failing that the nearest ancestor with an owner; failing that
// the least loaded live server.
static StorageServer* find_best_storage_server_for_creation(const char* rel_path) {
    TreeNode* deepest = nm->root;
    char* components[MAX_PATH_LENGTH];
    int component_count;
    parse_path_components(rel_path, components, &component_count);
    TreeNode* current = nm->root;
    for (int i = 0; i < component_count; i++) {
        TreeNode* next = NULL;
        for (int j = 0; j < current->child_count; j++) {
            if (strcmp(current->children[j]->name, components[i]) == 0) { next = current->children[j]; break; }
        }
        if (next == NULL) break;
        current = next;
        deepest = next;
    }
    for (int i = 0; i < component_count; i++) free(components[i]);

    for (TreeNode* n = deepest; n != NULL; n = n->parent) {
        StorageServer* best = NULL;
        for (int i = 0; i < n->server_count; i++) {
            if (n->storage_servers[i].for_backup || !server_is_live(n->storage_servers[i].sid)) continue;
            StorageServer* ss = nm->storage_servers[n->storage_servers[i].sid - 1];
            if (best == NULL || ss->current_load < best->current_load) best = ss;
        }
        if (best != NULL) return best;
    }
    StorageServer* best = NULL;
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        StorageServer* ss = nm->storage_servers[i];
        if (ss != NULL && ss->active == 1 && (best == NULL || ss->current_load < best->current_load)) best = ss;
    }
    return best;
}

// ----- replication -----------------------------------------------------------------------

static int live_server_count(void) {
    int n = 0;
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        if (nm->storage_servers[i] != NULL && nm->storage_servers[i]->active == 1) n++;
    }
    return n;
}

static void find_replicas(StorageServer* primary, StorageServer** r1, StorageServer** r2) {
    *r1 = *r2 = NULL;
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        StorageServer* s = nm->storage_servers[i];
        if (s == NULL || s->active != 1 || s == primary || s->backup_load >= MAX_BACKUP_OF) continue;
        if (*r1 == NULL || s->backup_load < (*r1)->backup_load) {
            *r2 = *r1;
            *r1 = s;
        } else if (*r2 == NULL || s->backup_load < (*r2)->backup_load) {
            *r2 = s;
        }
    }
}

// Ask one backup server to copy the given paths of `ss` into replica_<id>/.
static void send_replica_request(StorageServer* ss, StorageServer* backup, json_object* paths, json_object* types) {
    char folder[MAX_PATH_LENGTH];
    snprintf(folder, sizeof(folder), "replica_%d/", ss->id);
    json_object* req = json_object_new_object();
    json_object_object_add(req, "request_code", json_object_new_string("replica"));
    json_object_object_add(req, "request_id", json_object_new_int(-1));
    json_object_object_add(req, "client_id", json_object_new_int(-1));
    json_object_object_add(req, "parent_directory", json_object_new_string(folder));
    json_object_object_add(req, "storage_ip", json_object_new_string(ss->ip));
    json_object_object_add(req, "storage_port", json_object_new_int(ss->client_port));
    json_object_object_add(req, "paths", json_object_get(paths));
    json_object_object_add(req, "types", json_object_get(types));
    send_message(backup->sock, req);
    json_object_put(req);
}

// Copy everything that changed and is not being written right now. Runs under nm->lock.
static void flush_backups(StorageServer* ss) {
    if (ss->pending_backup_cnt == 0 || live_backup_count(ss) == 0) return;
    json_object* paths = json_object_new_array();
    json_object* types = json_object_new_array();
    int kept = 0;
    for (int i = 0; i < ss->pending_backup_cnt; i++) {
        TreeNode* node = find_node(nm->root, ss->pending_backup_paths[i]);
        if (node == NULL) {                       // deleted since: nothing to copy
            free(ss->pending_backup_paths[i]);
        } else if (node->is_written_to) {         // being written: try again next round
            ss->pending_backup_paths[kept] = ss->pending_backup_paths[i];
            ss->types_backup_paths[kept] = ss->types_backup_paths[i];
            kept++;
        } else {
            json_object_array_add(paths, json_object_new_string(ss->pending_backup_paths[i]));
            json_object_array_add(types, json_object_new_string(ss->types_backup_paths[i] ? "directory" : "file"));
            free(ss->pending_backup_paths[i]);
        }
    }
    ss->pending_backup_cnt = kept;
    if (json_object_array_length(paths) > 0) {
        if (ss->backup1 && ss->backup1->active == 1) send_replica_request(ss, ss->backup1, paths, types);
        if (ss->backup2 && ss->backup2->active == 1) send_replica_request(ss, ss->backup2, paths, types);
    }
    json_object_put(paths);
    json_object_put(types);
}

static void* backup_thread(void* arg) {
    int index = (int)(intptr_t)arg;
    while (1) {
        sleep(BACKUP_INTERVAL);
        pthread_mutex_lock(&nm->lock);
        StorageServer* ss = nm->storage_servers[index];
        if (ss != NULL && ss->active == 1) flush_backups(ss);
        pthread_mutex_unlock(&nm->lock);
    }
    return NULL;
}

// Give `ss` two backup servers and start copying its files to them. Needs nm->lock.
static void replicate_server(StorageServer* ss) {
    if (ss->backup1 != NULL || ss->backup2 != NULL) return;
    if (live_server_count() < 3) return;
    StorageServer *r1, *r2;
    find_replicas(ss, &r1, &r2);
    if (r1 == NULL || r2 == NULL) return;
    ss->backup1 = r1;
    ss->backup2 = r2;
    r1->backup_of[r1->backup_load++] = ss;
    r2->backup_of[r2->backup_load++] = ss;

    char folder[MAX_PATH_LENGTH];
    snprintf(folder, sizeof(folder), "replica_%d/", ss->id);
    StorageServer* backups[2] = {r1, r2};
    for (int b = 0; b < 2; b++) {
        json_object* req = json_object_new_object();
        json_object_object_add(req, "request_code", json_object_new_string("create_empty"));
        json_object_object_add(req, "request_id", json_object_new_int(-1));
        json_object_object_add(req, "client_id", json_object_new_int(-1));
        json_object_object_add(req, "path", json_object_new_string(folder));
        json_object_object_add(req, "type", json_object_new_boolean(1));
        send_message(backups[b]->sock, req);
        json_object_put(req);
    }

    if (ss->path_count > 0) {
        json_object* paths = json_object_new_array();
        json_object* types = json_object_new_array();
        for (int i = 0; i < ss->path_count; i++) {
            json_object_array_add(paths, json_object_new_string(ss->accessible_paths[i]));
            json_object_array_add(types, json_object_new_string(ss->types[i] ? "directory" : "file"));
        }
        send_replica_request(ss, r1, paths, types);
        send_replica_request(ss, r2, paths, types);
        json_object_put(paths);
        json_object_put(types);
    }

    // the tree records, for every file, which server holds a replica and whose it is
    for (int i = 0; i < ss->path_count; i++) {
        TreeNode* node = find_node(nm->root, ss->accessible_paths[i]);
        if (node == NULL) continue;
        add_server_to_node(node, r1->id, 1, ss->id);
        add_server_to_node(node, r2->id, 1, ss->id);
    }

    if (!ss->backup_thread_started) {
        pthread_t thread;
        if (pthread_create(&thread, NULL, backup_thread, (void*)(intptr_t)(ss->id - 1)) == 0) {
            pthread_detach(thread);
            ss->backup_thread_started = 1;
        }
    }
    fprintf(stderr, "server %d is backed up by %d and %d\n", ss->id, r1->id, r2->id);
}

static void replicate_all_unbacked(void) {
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        StorageServer* s = nm->storage_servers[i];
        if (s != NULL && s->active == 1) replicate_server(s);
    }
}

// ----- registration ------------------------------------------------------------------------

static void reply_status(int sock, const char* status, const char* key, const char* value) {
    json_object* r = json_object_new_object();
    json_object_object_add(r, "status", json_object_new_string(status));
    if (key != NULL) json_object_object_add(r, key, json_object_new_string(value));
    send_message(sock, r);
    json_object_put(r);
}

// Put a server's saved paths back in the tree as its own files.
static void reinstate_server(StorageServer* ss) {
    for (int i = 0; i < ss->path_count; i++) {
        const char* path = ss->accessible_paths[i];
        TreeNode* node = find_node(nm->root, path);
        if (node == NULL) {
            char* remaining = NULL;
            TreeNode* at = traverse_and_find_insertion_point(nm->root, path, &remaining);
            TreeNode* first = NULL;
            if (at != NULL && remaining != NULL && remaining[0] != '\0') {
                // paths are stored without a trailing slash; remember whether the last one is a directory
                char with_slash[MAX_PATH_LENGTH + 2];
                snprintf(with_slash, sizeof(with_slash), "%s%s", remaining, ss->types[i] ? "/" : "");
                add_remaining_path_to_tree(&at, with_slash, &first);
            }
            free(remaining);
            node = find_node(nm->root, path);
        }
        if (node == NULL) continue;
        // an entry left from when this server was only a replica becomes a primary entry again
        for (int k = 0; k < node->server_count; k++) {
            if (node->storage_servers[k].sid == ss->id) {
                node->storage_servers[k].for_backup = 0;
                node->storage_servers[k].sid_of_backup = -1;
            }
        }
        add_server_to_node(node, ss->id, 0, -1);
        node->only_read = false;
    }
    // servers that this one backs up have fallen behind while it was away
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        StorageServer* p = nm->storage_servers[i];
        if (p == NULL || p == ss || (p->backup1 != ss && p->backup2 != ss)) continue;
        for (int k = 0; k < p->path_count; k++) {
            if (!p->types[k]) queue_backup(p, p->accessible_paths[k], 0);
        }
    }
}

// Returns the server's index (id - 1) or -1. Takes nm->lock itself.
int handle_storage_server_registration(int client_socket, json_object* request) {
    json_object *ip_obj = NULL, *nm_port_obj = NULL, *client_port_obj = NULL, *paths_obj = NULL, *id_obj = NULL, *data_obj = NULL;
    json_object_object_get_ex(request, "ip", &ip_obj);
    json_object_object_get_ex(request, "nm_port", &nm_port_obj);
    json_object_object_get_ex(request, "client_port", &client_port_obj);
    json_object_object_get_ex(request, "paths", &paths_obj);
    json_object_object_get_ex(request, "ss_id", &id_obj);
    json_object_object_get_ex(request, "has_data", &data_obj);
    if (ip_obj == NULL || client_port_obj == NULL) {
        reply_status(client_socket, "failure", "error", "registration needs ip and client_port");
        return -1;
    }
    const char* ip = json_object_get_string(ip_obj);
    int client_port = json_object_get_int(client_port_obj);
    int has_data = (data_obj == NULL) ? 1 : json_object_get_int(data_obj);
    int wanted_id = (id_obj != NULL) ? json_object_get_int(id_obj) : 0;

    pthread_mutex_lock(&nm->lock);

    StorageServer* ss = NULL;
    int rejoin = 0;
    if (wanted_id > MAX_STORAGE_SERVERS) wanted_id = 0;
    if (wanted_id > 0) {
        ss = nm->storage_servers[wanted_id - 1];
        if (ss != NULL && ss->active == 1) {
            reply_status(client_socket, "failure", "error", "ssid already occupied!");
            pthread_mutex_unlock(&nm->lock);
            return -1;
        }
        rejoin = (ss != NULL);
    } else {
        for (int i = 0; i < nm->storage_server_count; i++) {
            StorageServer* s = nm->storage_servers[i];
            if (s != NULL && s->active == 0 && s->client_port == client_port && strcmp(s->ip, ip) == 0) {
                ss = s;
                rejoin = 1;
                break;
            }
        }
    }

    if (ss == NULL) {
        int slot = -1;
        if (wanted_id > 0) {
            slot = wanted_id - 1;
        } else {
            for (int i = 0; i < nm->storage_server_count; i++) {
                if (nm->storage_servers[i] == NULL) { slot = i; break; }
            }
            if (slot < 0 && nm->storage_server_count < MAX_STORAGE_SERVERS) slot = nm->storage_server_count;
        }
        if (slot < 0) {
            reply_status(client_socket, "error", "message", "Maximum storage servers reached");
            pthread_mutex_unlock(&nm->lock);
            return -1;
        }
        ss = (StorageServer*)calloc(1, sizeof(StorageServer));
        ss->id = slot + 1;
        ss->backup_of = (StorageServer**)calloc(MAX_BACKUP_OF, sizeof(StorageServer*));
        for (int i = 0; i < 256; i++) clear_request(&ss->processing_requests[i]);
        nm->storage_servers[slot] = ss;
        if (slot + 1 > nm->storage_server_count) nm->storage_server_count = slot + 1;
    }

    snprintf(ss->ip, sizeof(ss->ip), "%s", ip);
    ss->nm_port = (nm_port_obj != NULL) ? json_object_get_int(nm_port_obj) : 0;
    ss->client_port = client_port;
    ss->sock = client_socket;
    ss->active = 1;
    ss->last_heartbeat = time(NULL);
    ss->health_status_retries = 3;

    json_object* response = json_object_new_object();
    json_object_object_add(response, "status", json_object_new_string("success"));
    json_object_object_add(response, "ss_id", json_object_new_int(ss->id));
    send_message(client_socket, response);
    json_object_put(response);

    if (rejoin) {
        fprintf(stderr, "storage server %d is back (%s)\n", ss->id, has_data ? "its files are intact" : "its disk is empty");
        StorageServer* source = (ss->backup1 && ss->backup1->active == 1) ? ss->backup1
                              : (ss->backup2 && ss->backup2->active == 1) ? ss->backup2 : NULL;
        if (!has_data && source != NULL) {
            // The disk is gone: pull everything back from a replica. The server joins the tree
            // again when the copy has finished (see the "copy1" reply).
            char folder[MAX_PATH_LENGTH];
            snprintf(folder, sizeof(folder), "replica_%d/", ss->id);
            json_object* req = json_object_new_object();
            json_object_object_add(req, "request_code", json_object_new_string("copy1"));
            json_object_object_add(req, "request_id", json_object_new_int(-2));
            json_object_object_add(req, "client_id", json_object_new_int(-2));
            json_object_object_add(req, "destination_path", json_object_new_string(folder));
            json_object_object_add(req, "storage_ip", json_object_new_string(source->ip));
            json_object_object_add(req, "storage_port", json_object_new_int(source->client_port));
            json_object_object_add(req, "storage_path", json_object_new_string(""));
            json_object_object_add(req, "ssid", json_object_new_int(source->id));
            send_message(ss->sock, req);
            json_object_put(req);
        } else {
            reinstate_server(ss);
        }
    } else {
        int n = (paths_obj != NULL) ? (int)json_object_array_length(paths_obj) : 0;
        for (int i = 0; i < n; i++) {
            char norm[MAX_PATH_LENGTH];
            int is_dir;
            normalise_path(json_object_get_string(json_object_array_get_idx(paths_obj, i)), norm, sizeof(norm), &is_dir);
            if (norm[0] == '\0') continue;
            ss_add_path(ss, norm, is_dir);

            char* components[MAX_PATH_LENGTH];
            int component_count;
            parse_path_components(norm, components, &component_count);
            TreeNode* current = nm->root;
            for (int j = 0; j < component_count; j++) {
                TreeNode* next = NULL;
                for (int k = 0; k < current->child_count; k++) {
                    if (strcmp(current->children[k]->name, components[j]) == 0) { next = current->children[k]; break; }
                }
                if (next == NULL) {
                    next = create_tree_node(components[j], is_dir || (j < component_count - 1));
                    add_child_node(current, next);
                } else if (j == component_count - 1 && is_dir) {
                    next->is_directory = 1;
                }
                current = next;
            }
            if (component_count > 0) add_server_to_node(current, ss->id, 0, -1);
            for (int j = 0; j < component_count; j++) free(components[j]);
        }
    }

    replicate_all_unbacked();
    pthread_mutex_unlock(&nm->lock);
    return ss->id - 1;
}

// ----- replies from storage servers ----------------------------------------------------------

static void send_to_client_status(Client* cl, int reqid, const char* status, const char* message) {
    json_object* r = json_object_new_object();
    json_object_object_add(r, "request_id", json_object_new_int(reqid));
    json_object_object_add(r, "status", json_object_new_string(status));
    if (message != NULL) json_object_object_add(r, "message", json_object_new_string(message));
    send_message(cl->sock, r);
    json_object_put(r);
}

// The storage server finished creating a path. Primary: add it to the tree, then ask the
// backups to create it too. Backup: record that this server now holds a replica.
static void on_created(StorageServer* ss, const char* path) {
    if (strncmp(path, "replica_", 8) == 0) {
        int owner = atoi(path + 8);
        const char* slash = strchr(path, '/');
        if (owner <= 0 || slash == NULL) return;
        char rest[MAX_PATH_LENGTH];
        int is_dir;
        normalise_path(slash + 1, rest, sizeof(rest), &is_dir);
        if (rest[0] == '\0') return;                       // the replica folder itself
        TreeNode* node = find_node(nm->root, rest);
        // the new path and any directories created with it
        for (TreeNode* n = node; n != NULL && n != nm->root; n = n->parent) {
            int already = 0;
            for (int i = 0; i < n->server_count; i++) {
                if (n->storage_servers[i].sid == ss->id) already = 1;
            }
            if (already) break;
            add_server_to_node(n, ss->id, 1, owner);
        }
        return;
    }

    const char* rel_start = (strncmp(path, "myserver/", 9) == 0) ? path + 9 : path;
    char rel[MAX_PATH_LENGTH];
    int is_dir;
    normalise_path(rel_start, rel, sizeof(rel), &is_dir);
    if (rel[0] == '\0' || find_node(nm->root, rel) != NULL) return;

    char* remaining = NULL;
    TreeNode* at = traverse_and_find_insertion_point(nm->root, rel, &remaining);
    TreeNode* first = NULL;
    if (at != NULL && remaining != NULL) {
        char with_slash[MAX_PATH_LENGTH + 2];
        snprintf(with_slash, sizeof(with_slash), "%s%s", remaining, is_dir ? "/" : "");
        add_remaining_path_to_tree(&at, with_slash, &first);
    }
    free(remaining);
    if (first == NULL) return;
    add_server_to_subtree(first, ss->id, 0, -1);
    for (TreeNode* n = first; n != NULL; n = (n->child_count > 0) ? n->children[0] : NULL) {
        char* full = get_node_path(n);
        ss_add_path(ss, full, n->is_directory);
        free(full);
        n->last_modified = time(NULL);
    }
    // bring the replicas up to date with the same change
    StorageServer* backups[2] = {ss->backup1, ss->backup2};
    for (int b = 0; b < 2; b++) {
        if (backups[b] == NULL || backups[b]->active != 1) continue;
        char replica_path[MAX_PATH_LENGTH + 32];
        snprintf(replica_path, sizeof(replica_path), "replica_%d/%s%s", ss->id, rel, is_dir ? "/" : "");
        json_object* req = json_object_new_object();
        json_object_object_add(req, "request_code", json_object_new_string("create_empty"));
        json_object_object_add(req, "request_id", json_object_new_int(-1));
        json_object_object_add(req, "client_id", json_object_new_int(-1));
        json_object_object_add(req, "path", json_object_new_string(replica_path));
        json_object_object_add(req, "type", json_object_new_boolean(is_dir));
        send_message(backups[b]->sock, req);
        json_object_put(req);
    }
}

// The entry called `name` inside dest, created (and owned by dest_server) if it is not there yet.
static TreeNode* adopt_child(TreeNode* dest, const char* name, int is_dir, StorageServer* dest_server) {
    for (int j = 0; j < dest->child_count; j++) {
        if (strcmp(dest->children[j]->name, name) == 0) return dest->children[j];
    }
    TreeNode* node = create_tree_node(name, is_dir);
    add_child_node(dest, node);
    add_server_to_node(node, dest_server->id, 0, -1);
    char* full = get_node_path(node);
    ss_add_path(dest_server, full, is_dir);
    queue_backup(dest_server, full, is_dir);     // the new files reach the replicas with the next round
    free(full);
    return node;
}

// Copy the contents of src into dest (a directory) as new entries owned by dest_server.
static void copy_children_into(TreeNode* src, TreeNode* dest, StorageServer* dest_server) {
    for (int i = 0; i < src->child_count; i++) {
        TreeNode* child = src->children[i];
        TreeNode* mine = adopt_child(dest, child->name, child->is_directory, dest_server);
        mine->last_modified = time(NULL);
        if (child->is_directory && mine->is_directory) copy_children_into(child, mine, dest_server);
    }
}

// A copy finished on dest_server. The files are there; now the tree has to say so, and say
// that dest_server (not the source's server) holds them.
static void on_copied(StorageServer* dest_server, Request* req, const char* source_path) {
    TreeNode* dest = req != NULL ? req->corr_node : NULL;
    TreeNode* src = find_node(nm->root, source_path);
    if (dest == NULL || src == NULL || !dest->is_directory) return;
    dest->last_modified = time(NULL);
    if (src->is_directory) {
        copy_children_into(src, dest, dest_server);       // a directory's contents land in dest
    } else {
        TreeNode* mine = adopt_child(dest, src->name, 0, dest_server);   // a file lands under its own name
        mine->last_modified = time(NULL);
    }
}

// Reply from a storage server to a command the naming server sent it.
static void on_ns_reply(int sid, json_object* response) {
    StorageServer* ss = nm->storage_servers[sid];
    json_object *status_obj = NULL, *client_obj = NULL, *reqid_obj = NULL, *op_obj = NULL, *path_obj = NULL, *err_obj = NULL;
    json_object_object_get_ex(response, "status", &status_obj);
    json_object_object_get_ex(response, "client_id", &client_obj);
    json_object_object_get_ex(response, "request_id", &reqid_obj);
    json_object_object_get_ex(response, "operation", &op_obj);
    json_object_object_get_ex(response, "path", &path_obj);
    json_object_object_get_ex(response, "error", &err_obj);

    const char* status = status_obj ? json_object_get_string(status_obj) : "";
    const char* operation = op_obj ? json_object_get_string(op_obj) : "";
    const char* path = path_obj ? json_object_get_string(path_obj) : "";
    int client_index = client_obj ? json_object_get_int(client_obj) : -1;     // 0-based
    int reqid = reqid_obj ? json_object_get_int(reqid_obj) : 0;
    Client* cl = client_at(client_index);
    Request* pending = (cl != NULL && reqid > 0) ? find_pending(cl, reqid) : NULL;
    Request saved = {0};
    if (pending != NULL) saved = *pending;        // the table entry moves when the request completes

    // a storage server reports failure with the status "failure"; "error" is accepted too
    int ok = (strcmp(status, "success") == 0);
    if (!ok) {
        const char* why = err_obj ? json_object_get_string(err_obj) : "the storage server could not do this";
        fprintf(stderr, "server %d: %s of %s failed: %s\n", ss->id, operation, path, why);
        if (cl != NULL && reqid > 0) {
            if (pending != NULL) complete_request(cl, ss, reqid);
            send_to_client_status(cl, reqid, "error", why);
        }
        return;
    }

    if (strcmp(operation, "create_empty") == 0) {
        on_created(ss, path);
    } else if (strcmp(operation, "delete") == 0) {
        if (pending != NULL && saved.corr_node != NULL) {
            TreeNode* node = saved.corr_node;
            char* full = get_node_path(node);
            char gone[MAX_PATH_LENGTH];
            snprintf(gone, sizeof(gone), "%s", full);
            free(full);
            ss_remove_paths_under(ss, gone);
            complete_request(cl, ss, reqid);
            pending = NULL;
            // the replicas drop their copies once the original is gone
            StorageServer* backups[2] = {ss->backup1, ss->backup2};
            for (int b = 0; b < 2; b++) {
                if (backups[b] == NULL || backups[b]->active != 1) continue;
                char replica_path[MAX_PATH_LENGTH + 32];
                const char* rel = gone[0] == '/' ? gone + 1 : gone;
                snprintf(replica_path, sizeof(replica_path), "replica_%d/%s", ss->id, rel);
                json_object* req = json_object_new_object();
                json_object_object_add(req, "request_code", json_object_new_string("delete"));
                json_object_object_add(req, "request_id", json_object_new_int(-1));
                json_object_object_add(req, "client_id", json_object_new_int(-1));
                json_object_object_add(req, "path", json_object_new_string(replica_path));
                send_message(backups[b]->sock, req);
                json_object_put(req);
            }
            cleanup_empty_subtree2(node);
        }
    } else if (strcmp(operation, "copy") == 0) {
        if (pending != NULL) on_copied(ss, &saved, path);
    } else if (strcmp(operation, "copy1") == 0) {
        fprintf(stderr, "server %d restored from its replica\n", ss->id);
        reinstate_server(ss);
    }

    if (cl != NULL && reqid > 0) {
        if (find_pending(cl, reqid) != NULL) complete_request(cl, ss, reqid);
        send_to_client_status(cl, reqid, "success", NULL);
    }
}

// A storage server finished (or failed) a large asynchronous write.
static void on_client_reply(int sid, json_object* response) {
    StorageServer* ss = nm->storage_servers[sid];
    json_object *status_obj = NULL, *client_obj = NULL, *reqid_obj = NULL, *err_obj = NULL;
    json_object_object_get_ex(response, "status", &status_obj);
    json_object_object_get_ex(response, "client_id", &client_obj);
    json_object_object_get_ex(response, "client_request_id", &reqid_obj);
    json_object_object_get_ex(response, "error", &err_obj);
    int reqid = reqid_obj ? json_object_get_int(reqid_obj) : 0;
    // the client sends back the id the naming server gave it, which counts from 1
    Client* cl = client_at((client_obj ? json_object_get_int(client_obj) : 0) - 1);
    if (cl == NULL) return;

    Request* pending = find_pending(cl, reqid);
    if (pending != NULL) {
        if (pending->corr_node != NULL) {
            pending->corr_node->is_written_to = 0;
            pending->corr_node->last_modified = time(NULL);
        }
        complete_request(cl, ss, reqid);
    }
    int ok = status_obj && strcmp(json_object_get_string(status_obj), "success") == 0;
    json_object* r = json_object_new_object();
    json_object_object_add(r, "request_id", json_object_new_int(reqid));
    json_object_object_add(r, "status", json_object_new_string("previous_command"));
    json_object_object_add(r, "message", json_object_new_string(ok ? "success" : (err_obj ? json_object_get_string(err_obj) : "failure")));
    send_message(cl->sock, r);
    json_object_put(r);
}

// The connection to a storage server is gone (or was cut after missed heartbeats).
static void on_server_lost(int sid) {
    pthread_mutex_lock(&nm->lock);
    StorageServer* ss = nm->storage_servers[sid];
    ss->active = 0;
    fprintf(stderr, "storage server %d lost\n", ss->id);

    // writes in flight on this server fail; everything else it was doing is forgotten
    for (int i = 0; i < ss->current_load; i++) {
        Request* r = &ss->processing_requests[i];
        Client* cl = r->client_associated;
        if (r->is_write && r->corr_node != NULL) r->corr_node->is_written_to = 0;
        if (cl == NULL) continue;
        if (r->is_write) {
            char text[160];
            snprintf(text, sizeof(text), "write request with request id %d failed because of abrupt server closure!", r->reqid);
            json_object* msg = json_object_new_object();
            json_object_object_add(msg, "status", json_object_new_string("failure!"));
            json_object_object_add(msg, "message", json_object_new_string(text));
            send_message(cl->sock, msg);
            json_object_put(msg);
        }
        for (int j = 0; j < cl->pending_count; j++) {
            if (cl->pending_requests[j].reqid == r->reqid) {
                for (int k = j + 1; k < cl->pending_count; k++) cl->pending_requests[k - 1] = cl->pending_requests[k];
                cl->pending_count--;
                clear_request(&cl->pending_requests[cl->pending_count]);
                break;
            }
        }
    }
    for (int i = 0; i < 256; i++) clear_request(&ss->processing_requests[i]);
    ss->current_load = 0;

    // this server no longer holds anything; files with a replica stay readable
    for (int i = 0; i < ss->path_count; i++) {
        TreeNode* node = find_node(nm->root, ss->accessible_paths[i]);
        if (node == NULL) continue;
        remove_server_from_node(node, ss->id);        // nodes store 1-based ids
        if (!has_primary(node)) node->only_read = true;
    }
    PathDepth* path_depths = (PathDepth*)malloc(sizeof(PathDepth) * (ss->path_count > 0 ? ss->path_count : 1));
    if (path_depths != NULL) {
        for (int i = 0; i < ss->path_count; i++) {
            path_depths[i].path = ss->accessible_paths[i];
            path_depths[i].depth = calculate_path_depth(ss->accessible_paths[i]);
        }
        qsort(path_depths, ss->path_count, sizeof(PathDepth), compare_paths);
        for (int i = 0; i < ss->path_count; i++) {
            TreeNode* node = find_node(nm->root, path_depths[i].path);
            if (node != NULL) cleanup_empty_subtree(node);
        }
        free(path_depths);
    }
    close(ss->sock);
    pthread_mutex_unlock(&nm->lock);
}

// ----- requests from clients -----------------------------------------------------------------

static void reply_error(int sock, const char* message) {
    json_object* r = json_object_new_object();
    json_object_object_add(r, "status", json_object_new_string("error"));
    json_object_object_add(r, "message", json_object_new_string(message));
    send_message(sock, r);
    json_object_put(r);
}

static const char* string_field(json_object* req, const char* key) {
    json_object* o = NULL;
    if (!json_object_object_get_ex(req, key, &o) || o == NULL) return NULL;
    return json_object_get_string(o);
}

static void send_command(StorageServer* ss, json_object* cmd) {
    send_message(ss->sock, cmd);
    json_object_put(cmd);
}

static void client_read_like(Client* cl, int sock, json_object* req, const char* operation, int reqid) {
    const char* path = string_field(req, "path");
    if (path == NULL) { reply_error(sock, "no path given"); return; }
    int is_write = (strcmp(operation, "write") == 0);

    TreeNode* node = find_node(nm->root, path);
    if (node == NULL) { reply_error(sock, "no file location found!\n"); return; }
    if (node->is_directory) { reply_error(sock, "the requested path is a directory!\n"); return; }
    if (is_write && node->only_read) { reply_error(sock, "only read operation allowed on this path!\n"); return; }
    if (strcmp(operation, "get_info") != 0 && node->is_written_to) { reply_error(sock, "file is being written to!\n"); return; }

    int index = is_write ? pick_primary(node) : pick_read_server(node);
    if (index < 0) {
        reply_error(sock, is_write ? "the server holding this file is down, so it cannot be written\n"
                                   : "no live server holds this file\n");
        return;
    }
    pair entry = node->storage_servers[index];
    StorageServer* ss = nm->storage_servers[entry.sid - 1];
    if (register_request(cl, ss, reqid, node, is_write) != 0) { reply_error(sock, "too many requests in flight\n"); return; }

    if (is_write) {
        node->is_written_to = 1;
        node->last_modified = time(NULL);
        if (live_backup_count(ss) > 0) queue_backup(ss, path, 0);
    }

    json_object* response = json_object_new_object();
    json_object_object_add(response, "ip", json_object_new_string(ss->ip));
    json_object_object_add(response, "client_port", json_object_new_int(ss->client_port));
    if (entry.for_backup) {
        char folder[64];
        snprintf(folder, sizeof(folder), "replica_%d/", entry.sid_of_backup);
        json_object_object_add(response, "receive_from_replica", json_object_new_string(folder));
    }
    send_message(sock, response);
    json_object_put(response);
}

static void client_create(Client* cl, int sock, json_object* req, int reqid) {
    const char* path = string_field(req, "path");
    const char* name = string_field(req, "name");
    json_object* dir_obj = NULL;
    json_object_object_get_ex(req, "is_directory", &dir_obj);
    int is_dir = dir_obj ? json_object_get_boolean(dir_obj) : 0;
    if (path == NULL || name == NULL || name[0] == '\0') { reply_error(sock, "path and name are required"); return; }

    char joined[MAX_PATH_LENGTH];
    size_t plen = strlen(path);
    snprintf(joined, sizeof(joined), "%s%s%s", path, (plen > 0 && path[plen - 1] != '/') ? "/" : "", name);
    char rel[MAX_PATH_LENGTH];
    int slash;
    normalise_path(joined, rel, sizeof(rel), &slash);
    if (rel[0] == '\0' || strstr(rel, "..") != NULL) { reply_error(sock, "invalid path"); return; }
    if (find_node(nm->root, rel) != NULL) { reply_error(sock, "Path already exists"); return; }

    StorageServer* best = find_best_storage_server_for_creation(rel);
    if (best == NULL) { reply_error(sock, "No suitable storage server found"); return; }
    if (register_request(cl, best, reqid, NULL, 0) != 0) { reply_error(sock, "too many requests in flight\n"); return; }

    char full[MAX_PATH_LENGTH + 16];
    snprintf(full, sizeof(full), "myserver/%s%s", rel, is_dir ? "/" : "");
    json_object* cmd = json_object_new_object();
    json_object_object_add(cmd, "request_code", json_object_new_string("create_empty"));
    json_object_object_add(cmd, "request_id", json_object_new_int(reqid));
    json_object_object_add(cmd, "client_id", json_object_new_int(cl->id - 1));
    json_object_object_add(cmd, "path", json_object_new_string(full));
    json_object_object_add(cmd, "type", json_object_new_boolean(is_dir));
    send_command(best, cmd);
}

static void client_delete(Client* cl, int sock, json_object* req, int reqid) {
    const char* path = string_field(req, "path");
    if (path == NULL) { reply_error(sock, "no path given"); return; }
    TreeNode* node = find_node(nm->root, path);
    if (node == NULL) { reply_error(sock, "No server with the path found!"); return; }
    int index = pick_primary(node);
    if (index < 0) { reply_error(sock, "the server holding this file is down, so it cannot be deleted\n"); return; }
    StorageServer* ss = nm->storage_servers[node->storage_servers[index].sid - 1];
    if (register_request(cl, ss, reqid, node, 0) != 0) { reply_error(sock, "too many requests in flight\n"); return; }

    char rel[MAX_PATH_LENGTH];
    int slash;
    normalise_path(path, rel, sizeof(rel), &slash);
    char full[MAX_PATH_LENGTH + 16];
    snprintf(full, sizeof(full), "myserver/%s", rel);
    json_object* cmd = json_object_new_object();
    json_object_object_add(cmd, "request_id", json_object_new_int(reqid));
    json_object_object_add(cmd, "request_code", json_object_new_string("delete"));
    json_object_object_add(cmd, "client_id", json_object_new_int(cl->id - 1));
    json_object_object_add(cmd, "path", json_object_new_string(full));
    send_command(ss, cmd);
}

static void client_copy(Client* cl, int sock, json_object* req, int reqid) {
    const char* from = string_field(req, "path1");
    const char* to = string_field(req, "path2");
    if (from == NULL || to == NULL) { reply_error(sock, "source and destination are required"); return; }
    TreeNode* src = find_node(nm->root, from);
    if (src == NULL) { reply_error(sock, "No server with the source path found!"); return; }
    TreeNode* dest = find_node(nm->root, to);
    if (dest == NULL) { reply_error(sock, "No server with the dest path found!"); return; }
    if (!dest->is_directory) { reply_error(sock, "the destination is not a directory"); return; }
    int si = pick_primary(src), di = pick_primary(dest);
    if (si < 0 || di < 0) { reply_error(sock, "the server holding the source or destination is down\n"); return; }
    StorageServer* source = nm->storage_servers[src->storage_servers[si].sid - 1];
    StorageServer* target = nm->storage_servers[dest->storage_servers[di].sid - 1];
    if (register_request(cl, target, reqid, dest, 0) != 0) { reply_error(sock, "too many requests in flight\n"); return; }

    char from_rel[MAX_PATH_LENGTH], to_rel[MAX_PATH_LENGTH];
    int slash;
    normalise_path(from, from_rel, sizeof(from_rel), &slash);
    normalise_path(to, to_rel, sizeof(to_rel), &slash);
    json_object* cmd = json_object_new_object();
    json_object_object_add(cmd, "request_code", json_object_new_string("copy"));
    json_object_object_add(cmd, "request_id", json_object_new_int(reqid));
    json_object_object_add(cmd, "client_id", json_object_new_int(cl->id - 1));
    json_object_object_add(cmd, "destination_path", json_object_new_string(to_rel));
    json_object_object_add(cmd, "storage_ip", json_object_new_string(source->ip));
    json_object_object_add(cmd, "storage_port", json_object_new_int(source->client_port));
    json_object_object_add(cmd, "storage_path", json_object_new_string(from_rel));
    json_object_object_add(cmd, "ssid", json_object_new_int(source->id));
    send_command(target, cmd);
}

// One request from a client. Runs under nm->lock.
int handle_client_request(Client *cl, int client_socket, json_object *request) {
    json_object* id_obj = NULL;
    json_object_object_get_ex(request, "request_id", &id_obj);
    int reqid = id_obj ? json_object_get_int(id_obj) : 0;
    const char* operation = string_field(request, "operation");

    json_object* ack = json_object_new_object();
    json_object_object_add(ack, "ack", json_object_new_int(1));
    json_object_object_add(ack, "client_id", json_object_new_int(cl->id));
    send_message(client_socket, ack);
    json_object_put(ack);

    if (operation == NULL) {
        reply_error(client_socket, "no operation given");
    } else if (!strcmp(operation, "read") || !strcmp(operation, "write") || !strcmp(operation, "stream") || !strcmp(operation, "get_info")) {
        client_read_like(cl, client_socket, request, operation, reqid);
    } else if (!strcmp(operation, "create")) {
        client_create(cl, client_socket, request, reqid);
    } else if (!strcmp(operation, "delete")) {
        client_delete(cl, client_socket, request, reqid);
    } else if (!strcmp(operation, "copy")) {
        client_copy(cl, client_socket, request, reqid);
    } else if (!strcmp(operation, "list_all")) {
        json_object* paths = json_object_new_array();
        for (int i = 0; i < nm->root->child_count; i++) build_listing(nm->root->children[i], "", paths);
        json_object* response = json_object_new_object();
        json_object_object_add(response, "status", json_object_new_string("success"));
        json_object_object_add(response, "paths", paths);
        send_message(client_socket, response);
        json_object_put(response);
    } else {
        reply_error(client_socket, "unknown operation");
    }
    return 0;
}

// Finds or creates the record for this client. Returns its index, or -1.
int handle_client_connection(int client_socket, json_object* request) {
    json_object *ip_object = NULL, *port_object = NULL;
    json_object_object_get_ex(request, "client_ip", &ip_object);
    json_object_object_get_ex(request, "client_port", &port_object);
    if (ip_object == NULL || port_object == NULL) {
        fprintf(stderr, "client_ip or client_port missing\n");
        return -1;
    }
    const char* ip = json_object_get_string(ip_object);
    int port = json_object_get_int(port_object);

    pthread_mutex_lock(&nm->lock);
    Client* cl = NULL;
    for (int i = 0; i < nm->client_count; i++) {
        Client* c = nm->clients_in_queue[i];
        if (c != NULL && c->port == port && strcmp(c->ip, ip) == 0) { cl = c; break; }
    }
    if (cl == NULL) {
        int slot = -1;
        for (int i = 0; i < nm->client_count; i++) {
            if (nm->clients_in_queue[i] == NULL) { slot = i; break; }
        }
        if (slot < 0 && nm->client_count < MAX_CLIENTS) slot = nm->client_count++;
        if (slot < 0) {
            pthread_mutex_unlock(&nm->lock);
            return -1;
        }
        cl = (Client*)calloc(1, sizeof(Client));
        snprintf(cl->ip, sizeof(cl->ip), "%s", ip);
        cl->port = port;
        cl->id = slot + 1;
        for (int i = 0; i < 256; i++) clear_request(&cl->pending_requests[i]);
        nm->clients_in_queue[slot] = cl;
    }
    cl->sock = client_socket;
    int index = cl->id - 1;
    pthread_mutex_unlock(&nm->lock);
    return index;
}

// The client has gone: nothing it started may refer to it any more.
static void drop_client(int index) {
    pthread_mutex_lock(&nm->lock);
    Client* cl = nm->clients_in_queue[index];
    if (cl != NULL) {
        for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
            StorageServer* ss = nm->storage_servers[i];
            if (ss == NULL) continue;
            for (int j = 0; j < ss->current_load; j++) {
                Request* r = &ss->processing_requests[j];
                if (r->client_associated != cl) continue;
                if (r->is_write && r->corr_node != NULL) r->corr_node->is_written_to = 0;
                for (int k = j + 1; k < ss->current_load; k++) ss->processing_requests[k - 1] = ss->processing_requests[k];
                ss->current_load--;
                clear_request(&ss->processing_requests[ss->current_load]);
                j--;
            }
        }
        nm->clients_in_queue[index] = NULL;
        free(cl);
    }
    pthread_mutex_unlock(&nm->lock);
}

// ----- connection threads ---------------------------------------------------------------------

void* handle_connection(void* arg) {
    int sock = *((int*)arg);
    free(arg);

    json_object* request = receive_request(sock);
    if (request == NULL) {
        printf("Unsupported Format! Closing socket!\n");
        close(sock);
        return NULL;
    }
    json_object* type_obj = NULL;
    if (!json_object_object_get_ex(request, "type", &type_obj)) { close(sock); return NULL; }
    const char* type = json_object_get_string(type_obj);

    if (strcmp(type, "storage_server_register") == 0) {
        int sid = handle_storage_server_registration(sock, request);
        if (sid < 0) { close(sock); return NULL; }

        while (1) {
            json_object* response = receive_request(sock);
            if (response == NULL) break;
            pthread_mutex_lock(&nm->lock);
            nm->storage_servers[sid]->last_heartbeat = time(NULL);
            json_object* type_obj1 = NULL;
            json_object_object_get_ex(response, "type", &type_obj1);
            const char* type1 = type_obj1 ? json_object_get_string(type_obj1) : "";
            if (strcmp(type1, "naming_server_related") == 0) on_ns_reply(sid, response);
            else if (strcmp(type1, "client_related") == 0) on_client_reply(sid, response);
            pthread_mutex_unlock(&nm->lock);
            json_object_put(response);
        }
        on_server_lost(sid);
        return NULL;
    }

    if (strcmp(type, "client_request") == 0) {
        int cid = handle_client_connection(sock, request);
        if (cid < 0) { close(sock); return NULL; }

        pthread_mutex_lock(&nm->lock);
        handle_client_request(nm->clients_in_queue[cid], sock, request);
        pthread_mutex_unlock(&nm->lock);

        while (1) {
            json_object* message = receive_request(sock);
            if (message == NULL) break;
            json_object* type_obj1 = NULL;
            json_object_object_get_ex(message, "type", &type_obj1);
            const char* type1 = type_obj1 ? json_object_get_string(type_obj1) : "";

            pthread_mutex_lock(&nm->lock);
            Client* cl = nm->clients_in_queue[cid];
            if (cl != NULL && strcmp(type1, "client_ack") == 0) {
                json_object* id_obj = NULL;
                json_object_object_get_ex(message, "final_ack", &id_obj);
                int reqid = id_obj ? json_object_get_int(id_obj) : 0;
                Request* r = find_pending(cl, reqid);
                if (r != NULL) {
                    if (r->is_write && r->corr_node != NULL) {
                        r->corr_node->is_written_to = 0;
                        r->corr_node->last_modified = time(NULL);
                    }
                    complete_request(cl, r->server_associated, reqid);
                }
            } else if (cl != NULL && strcmp(type1, "client_request") == 0) {
                handle_client_request(cl, sock, message);
            }
            pthread_mutex_unlock(&nm->lock);
            json_object_put(message);
        }
        drop_client(cid);
        close(sock);
        return NULL;
    }

    close(sock);
    return NULL;
}

// Cleanup function
void cleanup_naming_server() {
    pthread_mutex_lock(&nm->lock);
    free_tree_node(nm->root);
    for (int i = 0; i < MAX_STORAGE_SERVERS; i++) {
        StorageServer* ss = nm->storage_servers[i];
        if (ss == NULL) continue;
        for (int j = 0; j < ss->path_count; j++) free(ss->accessible_paths[j]);
        free(ss->backup_of);
        free(ss);
    }
    for (int i = 0; i < MAX_CLIENTS; i++) free(nm->clients_in_queue[i]);
    pthread_mutex_unlock(&nm->lock);
    pthread_mutex_destroy(&nm->lock);
    close(nm->server_socket);
}

int main(int argc, char* argv[]) {
    setvbuf(stderr, NULL, _IONBF, 0);   // log lines must appear when they happen, also when redirected
    fd_log = open("log.txt", O_CREAT | O_RDWR | O_TRUNC, 0655);
    if(fd_log == -1) {
        fprintf(stderr, "couldn't open the log file!\n");
        return 0;
    }

    initialize_naming_server();
    // Create server socket
    nm->server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (nm->server_socket < 0) {
        perror("Socket creation failed");
        return 1;
    }

     fprintf(stderr, "hello\n");

    // Set socket options
    int opt = 1;
    if (setsockopt(nm->server_socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
        perror("Setsockopt failed");
        return 1;
    }
    fprintf(stderr, "hello\n");

    // Setup server address
    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(argc > 1 ? atoi(argv[1]) : 0);

    fprintf(stderr, "hello\n");

    // Bind
    if (bind(nm->server_socket, (struct sockaddr*)&server_addr,
        sizeof(server_addr)) < 0) {
        perror("Bind failed");
        return 1;
    }

    // Get the assigned port if using port 0
    socklen_t len = sizeof(server_addr);
    if (getsockname(nm->server_socket, (struct sockaddr*)&server_addr, &len) < 0) {
        perror("Getsockname failed");
        return 1;
    }
    fprintf(stderr, "hello\n");

    printf("%s\n", get_local_ip());
    printf("Naming Server started on port %d\n", ntohs(server_addr.sin_port));

    // Listen
    if (listen(nm->server_socket, 100) < 0) {
        perror("Listen failed");
        return 1;
    }

    // writing to a dead peer must return an error, not kill the process
    signal(SIGPIPE, SIG_IGN);

    pthread_t monitor;
    if (pthread_create(&monitor, NULL, monitor_heartbeats, NULL) != 0) {
        perror("Heartbeat monitor failed to start");
        return 1;
    }
    pthread_detach(monitor);

    // Accept connections
    while (1) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
       
        int* client_socket = malloc(sizeof(int));
        *client_socket = accept(nm->server_socket, (struct sockaddr*)&client_addr, &client_len);
        if (*client_socket < 0) {
            perror("Accept failed");
            free(client_socket);
            continue;
        }

        pthread_t thread;
        fprintf(stderr, "hello\n");
        if (pthread_create(&thread, NULL, handle_connection, client_socket) != 0) {
            perror("Thread creation failed");
            close(*client_socket);
            free(client_socket);
            continue;
        }
        pthread_detach(thread);
    }

    cleanup_naming_server();
    // close(fd_log);
    return 0;
}
