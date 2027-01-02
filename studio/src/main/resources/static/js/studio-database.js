var editor = null;
var globalResultset = null;
var globalExplainPlan = null;
var globalGraphMaxResult = 1000;
var globalCredentials = null;
var globalBasicAuth = null;
var globalUsername = null;
var globalSchemaTypes = null;
var globalSidebarTypeColors = {};
var globalFunctionReference = null;
var globalDatabaseList = [];

// ===== Searchable Database Selector Widget =====

function initSearchableDbSelect(containerId) {
  var $container = $("#" + containerId);
  if ($container.length === 0) return;
  $container.html(
    '<button type="button" class="db-select-toggle" aria-haspopup="true" aria-expanded="false">' +
      '<span class="db-name">—</span>' +
      '<span class="db-count"></span>' +
      '<i class="fa fa-caret-down"></i>' +
    '</button>' +
    '<div class="db-select-menu">' +
      '<input type="text" class="db-search-input" placeholder="Search databases..." autocomplete="off" />' +
      '<ul class="db-select-list"></ul>' +
    '</div>'
  );

  var $toggle = $container.find(".db-select-toggle");
  var $menu = $container.find(".db-select-menu");
  var $input = $container.find(".db-search-input");
  var $list = $container.find(".db-select-list");

  $toggle.on("click", function (e) {
    e.stopPropagation();
    var isOpen = $menu.hasClass("show");
    // Close all other open menus first
    $(".searchable-db-select .db-select-menu.show").removeClass("show");
    if (!isOpen) {
      $menu.addClass("show");
      $input.val("").trigger("input");
      $input.focus();
    }
  });

  $input.on("input", function () {
    var filter = $(this).val().toLowerCase();
    $list.find("li").each(function () {
      var $li = $(this);
      if ($li.hasClass("db-no-match")) {
        $li.remove();
        return;
      }
      var name = $li.attr("data-db") || "";
      $li.toggle(name.toLowerCase().indexOf(filter) !== -1);
    });
    var visible = $list.find("li:visible").length;
    $list.find(".db-no-match").remove();
    if (visible === 0)
      $list.append('<li class="db-no-match">No match</li>');
  });

  $input.on("click", function (e) {
    e.stopPropagation();
  });

  $input.on("keydown", function (e) {
    if (e.key === "Escape") {
      $menu.removeClass("show");
    } else if (e.key === "Enter") {
      var $visible = $list.find("li:visible").not(".db-no-match");
      if ($visible.length === 1)
        $visible.first().trigger("click");
    }
  });

  $list.on("click", "li", function (e) {
    e.stopPropagation();
    var $li = $(this);
    if ($li.hasClass("db-no-match")) return;
    var dbName = $li.attr("data-db");
    selectDbInWidget(dbName);
    $menu.removeClass("show");
    // Trigger database change event
    $(document).trigger("databaseChanged", [dbName]);
  });

  // Close menu on outside click
  $(document).on("click.dbselect_" + containerId, function () {
    $menu.removeClass("show");
  });

  // If databases were already loaded before this widget was initialized
  // (e.g. lazily-initialized tabs like AI), populate the freshly-created
  // widget from the cached list instead of waiting for the next refresh.
  if (globalDatabaseList && globalDatabaseList.length > 0) {
    var countLabel = "(" + globalDatabaseList.length + ")";
    for (var i = 0; i < globalDatabaseList.length; i++) {
      var db = escapeHtml(globalDatabaseList[i]);
      $list.append('<li data-db="' + db + '">' + db + '</li>');
    }
    $container.find(".db-count").text(countLabel);
    var current = getCurrentDatabase();
    if (current && globalDatabaseList.indexOf(current) !== -1)
      selectDbInWidget(current);
    else
      selectDbInWidget(globalDatabaseList[0]);
  }
}

function selectDbInWidget(dbName) {
  $(".searchable-db-select").each(function () {
    var $w = $(this);
    $w.find(".db-name").text(dbName || "—");
    $w.attr("data-selected", dbName || "");
    $w.find(".db-select-list li").removeClass("active");
    filterByAttribute($w.find(".db-select-list li"), "data-db", dbName).addClass("active");
  });
}

function updateSearchableDbSelects(databases, selected) {
  globalDatabaseList = databases || [];
  var countLabel = databases.length > 0 ? "(" + databases.length + ")" : "";

  $(".searchable-db-select").each(function () {
    var $w = $(this);
    var $list = $w.find(".db-select-list");
    $list.empty();
    for (var i = 0; i < databases.length; i++) {
      var db = escapeHtml(databases[i]);
      $list.append('<li data-db="' + db + '">' + db + '</li>');
    }
    $w.find(".db-count").text(countLabel);
    $w.find(".db-search-input").val("");
  });

  if (selected && databases.indexOf(selected) !== -1)
    selectDbInWidget(selected);
  else if (databases.length > 0)
    selectDbInWidget(databases[0]);
  else
    selectDbInWidget("");
}

// Register arcadedb-sql MIME type eagerly so the editor can use it before JSON loads
(function() {
  if (typeof CodeMirror !== "undefined") {
    var basicKw = "select insert update delete create alter drop truncate from where and or not in is null set into values as asc desc order by group having limit offset distinct join left right inner outer on between like exists count sum avg min max begin commit rollback return match traverse let if else vertex edge document type property index bucket";
    var kwObj = {};
    basicKw.split(" ").forEach(function(w) { kwObj[w] = true; });
    CodeMirror.defineMIME("arcadedb-sql", {
      name: "sql",
      keywords: kwObj,
      builtin: {},
      atoms: { "false": true, "true": true, "null": true },
      operatorChars: /^[*+\-%<>!=&|~^\/\?]/
    });
  }
})();

var SESSION_STORAGE_KEY = "arcadedb-session";
var USERNAME_STORAGE_KEY = "arcadedb-username";

function make_base_auth(user, password) {
  var tok = user + ":" + password;
  var hash = btoa(tok);
  return "Basic " + hash;
}

function getStoredSession() {
  return localStorage.getItem(SESSION_STORAGE_KEY);
}

function getStoredUsername() {
  return localStorage.getItem(USERNAME_STORAGE_KEY);
}

function storeSession(token, username) {
  localStorage.setItem(SESSION_STORAGE_KEY, token);
  localStorage.setItem(USERNAME_STORAGE_KEY, username);
}

function clearSession() {
  localStorage.removeItem(SESSION_STORAGE_KEY);
  localStorage.removeItem(USERNAME_STORAGE_KEY);
}

function initSessionFromStorage() {
  var storedToken = getStoredSession();
  var storedUsername = getStoredUsername();
  if (storedToken) {
    globalCredentials = "Bearer " + storedToken;
    globalUsername = storedUsername;
    return true;
  }
  return false;
}

// Re-entry guard: when many AJAX calls are pending and the server has lost the
// session (typically after a server restart), every one of them returns 401.
// Without the flag we'd reset the UI multiple times and stack notifications.
var sessionExpirationHandled = false;

// Returns true if the URL points at the local API and uses our session token,
// so a 401 from there means our token is no longer valid (server restarted, session
// removed or token expired). External URLs (datasets repo, etc.) are ignored.
function isLocalApiUrl(url) {
  if (!url) return false;
  if (url.indexOf("://") !== -1) return false;
  return url.indexOf("api/v1/") === 0 || url.indexOf("/api/v1/") !== -1;
}

function handleSessionExpired() {
  if (sessionExpirationHandled) return;
  if (!globalCredentials) return;

  sessionExpirationHandled = true;

  clearSession();
  globalCredentials = null;
  globalUsername = null;
  resetQueryTabs();

  $("#studioPanel").hide();
  $("#welcomePanel").hide();

  if (typeof showLoginPopup === "function")
    showLoginPopup();

  if (typeof globalNotify === "function")
    globalNotify("Session Expired", "Your session has expired. Please log in again.", "warning", null, "session-expired");

  // Allow the next 401 (after the user logs back in) to be handled again.
  setTimeout(function () { sessionExpirationHandled = false; }, 2000);
}

// Global jQuery handler: any 401 returned by an authenticated API call
// (other than login/logout, which 401 for legitimate reasons) means the
// session is no longer valid. Reset the UI back to the login screen.
$(document).ajaxError(function (event, jqXHR, ajaxSettings) {
  if (!jqXHR || jqXHR.status !== 401) return;

  var url = (ajaxSettings && ajaxSettings.url) || "";
  if (!isLocalApiUrl(url)) return;
  if (url.indexOf("api/v1/login") !== -1) return;
  if (url.indexOf("api/v1/logout") !== -1) return;

  handleSessionExpired();
});

function login() {
  var userName = $("#inputUserName").val().trim();
  if (userName.length == 0) {
    console.warn("Username is empty");
    return;
  }

  var userPassword = $("#inputUserPassword").val().trim();
  if (userPassword.length == 0) {
    console.warn("Password is empty");
    return;
  }

  console.log("Starting login process for user:", userName);
  $("#loginSpinner").show();

  var basicAuth = make_base_auth(userName, userPassword);

  // Call the login endpoint to get a session token
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/login",
      timeout: 30000,
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", basicAuth);
      },
    })
    .done(function (data) {
      console.log("Login successful, received token");

      // Store the session token
      var token = data.token;
      var username = data.user;
      storeSession(token, username);

      // Set global credentials to use Bearer token
      globalCredentials = "Bearer " + token;
      globalBasicAuth = basicAuth;
      globalUsername = username;

      // A "Session Expired" warning from an earlier expiration is now stale: dismiss it.
      if (typeof dismissNotification === "function")
        dismissNotification("session-expired");

      console.log("Session stored, calling updateDatabases");

      updateDatabases(function () {
        console.log("Login complete, initializing query editor");
        initQuery();
        if (typeof studioRouteReady === "function") studioRouteReady();
      });
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      console.error("Login failed:", {
        status: jqXHR.status,
        statusText: jqXHR.statusText,
        textStatus: textStatus,
        errorThrown: errorThrown,
        responseText: jqXHR.responseText
      });

      var errorMessage = "Login failed";
      if (jqXHR.status === 401) {
        errorMessage = "Invalid username or password";
      } else if (jqXHR.status === 403) {
        errorMessage = "Access denied";
      } else if (jqXHR.status === 0) {
        errorMessage = "Cannot connect to server. Please check if ArcadeDB is running.";
      } else if (textStatus === "timeout") {
        errorMessage = "Connection timeout. Please try again.";
      } else if (jqXHR.responseText) {
        try {
          var json = JSON.parse(jqXHR.responseText);
          errorMessage = json.error || json.detail || errorMessage;
        } catch (e) {
          errorMessage = jqXHR.responseText;
        }
      }

      if (typeof globalNotify === 'function') {
        globalNotify("Login Error", errorMessage, "danger");
      } else {
        alert("Login Error: " + errorMessage);
      }

      $("#inputUserName").focus().select();
    })
    .always(function () {
      $("#loginSpinner").hide();
    });
}

function logout() {
  globalConfirm(
    "Log Out",
    "Are you sure you want to log out?",
    "warning",
    function () {
      // Call the logout endpoint to invalidate the session
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/logout",
          timeout: 10000,
          beforeSend: function (xhr) {
            if (globalCredentials) {
              xhr.setRequestHeader("Authorization", globalCredentials);
            }
          },
        })
        .always(function () {
          // Clear session regardless of server response
          clearSession();
          globalCredentials = null;
          globalUsername = null;
          // Nothing of this user's results stays for the next login
          resetQueryTabs();

          // Show login page and hide studio panel
          $("#studioPanel").hide();
          showLoginPopup();

          // Clear form fields
          $("#inputUserName").val("");
          $("#inputUserPassword").val("");
        });
    }
  );
}

function showLoginPopup() {
  if (typeof studioRouteLoggedOut === "function") studioRouteLoggedOut();
  $("#studioPanel").hide();
  $("#loginPage").show();
  if (typeof loginNetworkInit === 'function') loginNetworkInit();
  setTimeout(function() { $("#inputUserName").focus().select(); }, 400);
}

function hideLoginPage() {
  if (typeof loginNetworkStop === 'function') loginNetworkStop();
  $("#loginPage").hide();
}

function editorFocus() {
  let value = editor.getValue();
  editor.setValue("");
  editor.setValue(value);

  editor.setCursor(editor.lineCount(), 0);
  editor.focus();
}

function updateDatabases(callback, preferSelected) {
  let selected = preferSelected || getCurrentDatabase();
  if (selected == null || selected == "") selected = globalStorageLoad("database.current");

  console.log("Making AJAX request to api/v1/databases");
  jQuery
    .ajax({
      type: "GET",
      url: "api/v1/databases",
      timeout: 30000, // 30 second timeout for slow servers
      beforeSend: function (xhr) {
        console.log("Setting authorization header");
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      console.log("Login successful, received data:", data);

      if (!data) {
        console.error("No data received from server");
        globalNotifyError("No data received from server");
        return;
      }

      if (!data.version) {
        console.error("Invalid response data - missing version:", data);
        globalNotifyError("Invalid response from server - missing version");
        return;
      }

      let version = data.version;
      let pos = data.version.indexOf("(build");
      if (pos > -1) {
        version = version.substring(0, pos);
      }

      $("#version").html(version);
      console.log("Set version to:", version);

      var databases = [];
      if (data.result && Array.isArray(data.result)) {
        databases = data.result;
        console.log("Populated database options:", data.result);
      } else {
        console.warn("No databases found in response:", data);
      }

      var effectiveSelected = null;
      if (selected != null && selected != "" && databases.length > 0) {
        effectiveSelected = databases.includes(selected) ? selected : databases[0];
      } else if (databases.length > 0) {
        effectiveSelected = databases[0];
      }
      updateSearchableDbSelects(databases, effectiveSelected);

      // Update current database display
      try {
        $("#currentDatabase").text(getCurrentDatabase());
      } catch (e) {
        console.warn("Error updating current database display:", e);
      }

      // This is the critical part - set the user info for "Connected as" text
      // Handle both query and database user elements
      let username = data.user || globalUsername || 'unknown';
      $("#queryUser").html(username);
      $("#databaseUser").html(username);
      console.log("Set user to:", username);

      // CRITICAL: Always hide login and show studio, even if other operations fail
      hideLoginPage();
      $("#welcomePanel").hide();
      $("#studioPanel").show();
      console.log("UI updated - login page hidden, studio panel shown");

      if (databases.length === 0)
        showQuickStart();
      else
        hideQuickStart();

      // These operations should not block login completion
      try {
        displaySchema();
      } catch (e) {
        console.warn("Error displaying schema:", e);
      }

      try {
        displayDatabaseSettings();
      } catch (e) {
        console.warn("Error displaying database settings:", e);
      }

      // Execute callback if provided
      if (callback) {
        console.log("Executing callback");
        try {
          callback();
        } catch (e) {
          console.warn("Error in login callback:", e);
        }
      }
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      console.error("Database fetch failed:", {
        status: jqXHR.status,
        statusText: jqXHR.statusText,
        textStatus: textStatus,
        errorThrown: errorThrown,
        responseText: jqXHR.responseText
      });

      // 401 is already handled by the global ajaxError hook (handleSessionExpired).
      // Just stop here so no error toast is shown for the expired-session case.
      if (jqXHR.status === 401)
        return;

      let errorMessage = "Failed to fetch databases";
      if (jqXHR.status === 403) {
        errorMessage = "Access denied";
      } else if (jqXHR.status === 0) {
        errorMessage = "Cannot connect to server. Please check if ArcadeDB is running.";
      } else if (textStatus === "timeout") {
        errorMessage = "Connection timeout. Please try again.";
      } else if (jqXHR.responseText) {
        try {
          let json = JSON.parse(jqXHR.responseText);
          errorMessage = json.error || json.detail || errorMessage;
        } catch (e) {
          errorMessage = jqXHR.responseText;
        }
      }

      if (typeof globalNotify === 'function') {
        globalNotify("Error", errorMessage, "danger");
      } else {
        alert("Error: " + errorMessage);
      }
    })
    .always(function (data) {
      console.log("Database fetch completed, hiding spinner");
      $("#loginSpinner").hide();
    });
}

function createDatabase() {
  let html = "<label for='inputCreateDatabaseName'>Enter the database name:</label>" +
    "<input class='form-control mt-2' id='inputCreateDatabaseName' data-enter-click='globalModalConfirmBtn'>";

  globalPrompt("Create a new database", html, "Create", function() {
    // encodeURI() is the wrong encoder for a command payload, the same mistake as escapeHtml() into a URL: a name
    // typed as `my db` used to CREATE the database under the name `my%20db` (issue #6830)
    let database = $("#inputCreateDatabaseName").val().trim();
    if (database == "") {
      globalNotify("Error", "Database name empty", "danger");
      return;
    }

    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/server",
        data: JSON.stringify({ command: "create database " + database }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        updateDatabases(null, database);
      })
      .fail(function (jqXHR, textStatus, errorThrown) {
        globalNotifyError(jqXHR.responseText);
      });
  });
}

// ===== Quick Start Panel (shown when no databases exist) =====

var sampleDatasets = null;
var datasetsBaseUrl = "https://github.com/ArcadeData/arcadedb-datasets/raw/main/";
var datasetsJsonUrl = "https://raw.githubusercontent.com/ArcadeData/arcadedb-datasets/main/datasets.json";

function formatNumber(n) {
  if (n >= 1000000) return (n / 1000000).toFixed(1) + "M";
  if (n >= 1000) return (n / 1000).toFixed(n >= 10000 ? 0 : 1) + "K";
  return "" + n;
}

function showQuickStart() {
  if (sampleDatasets != null) {
    renderQuickStartCards();
    return;
  }

  $("#quickStartDatasets").html(
    '<div class="col-12 text-center text-muted" style="padding: 40px;"><i class="fa fa-spinner fa-spin"></i> Loading datasets...</div>'
  );
  $("#quickStartOverlay").hide();
  $("#quickStartPanel").show();
  $("#mainTabContent").hide();

  jQuery.ajax({
    type: "GET",
    url: datasetsJsonUrl,
    dataType: "json",
    timeout: 10000
  }).done(function(data) {
    sampleDatasets = data.datasets || [];
    renderQuickStartCards();
  }).fail(function() {
    $("#quickStartDatasets").html(
      '<div class="col-12 text-center text-muted" style="padding: 40px;">Unable to load sample datasets. Create a database manually using the button above.</div>'
    );
  });
}

function buildDatasetCardHtml(ds, fromModal) {
  var parts = [];
  if (ds.vertices != null) parts.push(formatNumber(ds.vertices) + " vertices");
  if (ds.edges != null) parts.push(formatNumber(ds.edges) + " edges");
  if (ds.fileSizeMB != null) parts.push(ds.fileSizeMB < 1 ? (ds.fileSizeMB * 1000).toFixed(0) + " KB" : ds.fileSizeMB.toFixed(1) + " MB");
  var stats = parts.length > 0 ? '<div class="text-muted" style="font-size: 0.75rem; margin-top: 4px;">' + parts.join(" &middot; ") + '</div>' : "";
  var infoLink = ds.url ? ' <a class="quick-start-card-info" href="' + escapeHtml(ds.url) + '" target="_blank" rel="noopener" data-stop-propagation title="More info" aria-label="More info about ' + escapeHtml(ds.name) + '" style="color: #aaa; font-size: 0.8rem;"><i class="fa fa-circle-info" aria-hidden="true"></i></a>' : "";
  var importArgs = fromModal ? [ds.name, ds.path, ds.format, true] : [ds.name, ds.path, ds.format];
  // THE IMPORT IS A REAL BUTTON SO THE CARD IS REACHABLE WITH TAB AND TRIGGERED WITH ENTER/SPACE (ISSUE #9375). IT WRAPS
  // THE NAME ONLY, BECAUSE A BUTTON CANNOT HOLD THE INFO LINK: ITS ::after STRETCHES OVER THE CARD SO A CLICK ANYWHERE ON
  // THE CARD STILL IMPORTS, AND THE INFO LINK IS LIFTED ABOVE THAT LAYER (SEE studio.css)
  return '<div class="col-md-4">' +
    '<div class="card quick-start-card">' +
      '<div class="card-body text-center" style="padding: 20px 16px;">' +
        '<i class="fa ' + escapeHtml(ds.icon) + '" aria-hidden="true" style="font-size: 2rem; color: var(--color-brand-text); margin-bottom: 10px; display: block;"></i>' +
        '<div style="font-weight: 600; font-size: 0.95rem; margin-bottom: 4px;">' +
          '<button type="button" class="quick-start-card-button"' + studioAction("importSampleDatabase", importArgs) + ' aria-label="Import sample database ' + escapeHtml(ds.name) + '">' + escapeHtml(ds.name) + '</button>' +
          infoLink +
        '</div>' +
        '<div class="text-muted" style="font-size: 0.8rem;">' + escapeHtml(ds.description) + '</div>' +
        stats +
      '</div>' +
    '</div>' +
  '</div>';
}

function renderQuickStartCards() {
  var html = "";
  for (var i = 0; i < sampleDatasets.length; i++)
    html += buildDatasetCardHtml(sampleDatasets[i], false);
  $("#quickStartDatasets").html(html);
  $("#quickStartOverlay").hide();
  $("#quickStartPanel").show();
  $("#mainTabContent").hide();
}

function hideQuickStart() {
  $("#quickStartOverlay").hide();
  $("#quickStartPanel").hide();
  $("#mainTabContent").show();
}

function importSampleDatabase(name, path, format, fromModal) {
  var url = datasetsBaseUrl + path;
  var overlay = fromModal ? "#importDatasetOverlay" : "#quickStartOverlay";
  var isRestore = (format === "arcadedb");

  $(overlay).html(
    '<div class="import-progress"><div class="spinner-border text-primary" style="width: 3rem; height: 3rem;"></div>' +
    '<h5 id="importProgressTitle" style="margin-top: 16px; font-weight: 600;">Importing ' + escapeHtml(name) + '...</h5>' +
    '<p id="importProgressMsg" style="color: var(--text-secondary, #888);">Connecting to server...</p></div>'
  ).css("display", "flex");

  var onComplete = function() {
    globalNotify("Success", name + " imported successfully!", "success");
    if (fromModal)
      bootstrap.Modal.getInstance(document.getElementById("importDatasetModal")).hide();
    updateDatabases(null, name);
  };
  var onError = function(msg) {
    globalNotifyError(msg || "Import failed");
    $(overlay).hide();
  };

  // Use SSE streaming for real-time progress
  var command = isRestore ? "restore database " + name + " " + url : "import database " + name + " " + url;
  importWithSSE(command, onComplete, onError);
}

function importWithSSE(command, onComplete, onError, extraBody) {
  var body = { command: command };
  if (extraBody)
    for (var k in extraBody) body[k] = extraBody[k];
  fetch("api/v1/server", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Authorization": globalCredentials,
      "Accept": "text/event-stream"
    },
    body: JSON.stringify(body)
  }).then(function(response) {
    if (response.status === 401) {
      handleSessionExpired();
      onError("Session expired");
      return;
    }
    if (!response.ok) {
      response.text().then(function(t) { onError(t); });
      return;
    }
    var reader = response.body.getReader();
    var decoder = new TextDecoder();
    var buffer = "";

    function processChunk(result) {
      if (result.done) return;
      buffer += decoder.decode(result.value, { stream: true });
      var lines = buffer.split("\n");
      buffer = lines.pop(); // keep incomplete line in buffer
      for (var i = 0; i < lines.length; i++) {
        var line = lines[i].trim();
        if (!line.startsWith("data: ")) continue;
        try {
          var event = JSON.parse(line.substring(6));
          if (event.status === "completed") {
            onComplete();
            return;
          } else if (event.status === "error") {
            onError(event.message);
            return;
          } else if (event.status === "progress") {
            var msg = event.message || "";
            if (event.vertices != null || event.edges != null) {
              var parts = [];
              if (event.vertices) parts.push(formatNumber(event.vertices) + " vertices");
              if (event.edges) parts.push(formatNumber(event.edges) + " edges");
              if (event.parsed) parts.push(formatNumber(event.parsed) + " parsed");
              msg = parts.join(" &middot; ");
            }
            if (msg) $("#importProgressMsg").html(msg);
          }
        } catch (e) { /* ignore malformed events */ }
      }
      reader.read().then(processChunk);
    }
    reader.read().then(processChunk);
  }).catch(function(err) {
    onError(err.message || "Connection failed");
  });
}

function showImportDatasetModal() {
  var renderCards = function() {
    var html = "";
    for (var i = 0; i < sampleDatasets.length; i++)
      html += buildDatasetCardHtml(sampleDatasets[i], true);
    $("#importDatasetCards").html(html);
    $("#importDatasetOverlay").hide();
  };

  if (sampleDatasets != null) {
    renderCards();
  } else {
    $("#importDatasetCards").html(
      '<div class="col-12 text-center text-muted" style="padding: 40px;"><i class="fa fa-spinner fa-spin"></i> Loading datasets...</div>'
    );
    jQuery.ajax({
      type: "GET",
      url: datasetsJsonUrl,
      dataType: "json",
      timeout: 10000
    }).done(function(data) {
      sampleDatasets = data.datasets || [];
      renderCards();
    }).fail(function() {
      $("#importDatasetCards").html(
        '<div class="col-12 text-center text-muted" style="padding: 40px;">Unable to load sample datasets.</div>'
      );
    });
  }

  new bootstrap.Modal(document.getElementById("importDatasetModal")).show();
}

function dropDatabase() {
  // HOLD THE RAW NAME AND ESCAPE AT THE HTML SINKS: HTML-ESCAPING AT THE SOURCE MADE THE TYPED-NAME CONFIRMATION BELOW
  // COMPARE AGAINST `a&amp;b` AND SENT THAT NAME TO THE SERVER AS THE ONE TO DROP (ISSUE #6830)
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  globalConfirm(
    "Drop database",
    "Are you sure you want to drop the database<br><b>" + escapeHtml(database) + "</b>?<br>WARNING: The operation cannot be undone.",
    "warning",
    function () {
      globalPrompt(
        "Confirm drop database",
        "Type the database name to confirm:<br><b>" + escapeHtml(database) + "</b>" +
        "<input type='text' id='dropDatabaseConfirmInput' class='form-control mt-2' placeholder='Database name'>",
        "Drop",
        function (values) {
          var typed = values["dropDatabaseConfirmInput"] || "";
          if (typed !== database) {
            globalNotify("Drop cancelled", "Database name does not match.", "warning");
            return;
          }
          jQuery
            .ajax({
              type: "POST",
              url: "api/v1/server",
              data: JSON.stringify({ command: "drop database " + database }),
              beforeSend: function (xhr) {
                xhr.setRequestHeader("Authorization", globalCredentials);
              },
            })
            .done(function (data) {
              updateDatabases();
            })
            .fail(function (jqXHR, textStatus, errorThrown) {
              globalNotifyError(jqXHR.responseText);
            });
        },
      );
    },
  );
}

function resetDatabase() {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  globalConfirm(
    "Reset database",
    "Are you sure you want to reset the database '" + escapeHtml(database) + "' (All data will be deleted)?<br>WARNING: The operation cannot be undone.",
    "warning",
    function () {
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/server",
          data: JSON.stringify({ command: "drop database " + database }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          jQuery
            .ajax({
              type: "POST",
              url: "api/v1/server",
              data: JSON.stringify({ command: "create database " + database }),
              beforeSend: function (xhr) {
                xhr.setRequestHeader("Authorization", globalCredentials);
              },
            })
            .done(function (data) {
              updateDatabases(null, database);
            })
            .fail(function (jqXHR, textStatus, errorThrown) {
              globalNotifyError(jqXHR.responseText);
            });
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    },
  );
}

function backupDatabase() {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  globalConfirm(
    "Backup database",
    "Are you sure you want to backup the database '" + escapeHtml(database) + "'?<br>The database archive will be created under the 'backup' directory of the server.",
    "info",
    function () {
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/command/" + encodeDatabaseName(database),
          data: JSON.stringify({
            language: "sql",
            command: "backup database",
            serializer: "record",
          }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          globalNotify("Backup completed", "File: " + data.result[0].backupFile, "success");
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    },
  );
}

function dropProperty(type, property) {
  let database = getCurrentDatabase();
  if (database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  globalConfirm(
    "Drop property",
    "Are you sure you want to drop the property '" + property + "' on type '" + type + "'?<br>WARNING: The operation cannot be undone.",
    "warning",
    function () {
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/command/" + encodeDatabaseName(database),
          data: JSON.stringify({
            language: "sql",
            command: "drop property " + quoteSqlName(type) + "." + quoteSqlName(property),
            serializer: "record",
          }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          displaySchema(function () {
            if (type) showTypeDetail(type);
          });
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    },
  );
}

function dropIndex(indexName, type) {
  let database = getCurrentDatabase();
  if (database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  globalConfirm(
    "Drop index",
    "Are you sure you want to drop the index '" + indexName + "'?<br>WARNING: The operation cannot be undone.",
    "warning",
    function () {
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/command/" + encodeDatabaseName(database),
          data: JSON.stringify({
            language: "sql",
            command: "drop index " + quoteSqlName(indexName),
            serializer: "record",
          }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          displaySchema(function () {
            if (type) showTypeDetail(type);
          });
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    },
  );
}

// Run REBUILD TYPE <name> WITH repartition = true and refresh the schema view on success. The
// command is potentially long-running on large types (linear in record count); keep the user
// informed via Toast notifications and re-render the type detail when done so the warning
// banner disappears as soon as the flag is cleared. Records get NEW RIDs on relocation, so
// types with inbound edges should not run this without re-pointing those edges first.
function runRepartition(typeName) {
  let database = getCurrentDatabase();
  if (database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }
  // Defence-in-depth: the SQL command interpolates {@code typeName} inside backtick-quoted
  // identifier syntax. A literal backtick in the name would close the quoting and let the
  // remainder of the name run as DDL. Standard schema creation refuses such names, but a
  // forged schema.json or a mis-behaving migration tool could plant one. Validate against a
  // strict identifier shape here so the server never sees a back-channel injection.
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(typeName)) {
    globalNotify("Error",
      "Cannot run repartition on type with non-identifier characters in its name. Rename the type first.",
      "danger");
    return;
  }
  globalConfirm(
    "Run repartition rebuild",
    "REBUILD TYPE <b>" + escapeHtml(typeName) + "</b> WITH repartition = true<br><br>" +
    "This walks every record and moves rows whose current bucket no longer matches the partition strategy. " +
    "Linear in record count - large types may take minutes.<br><br>" +
    "<b>Warning:</b> records that move get a NEW RID. Inbound edges or RID-pinned references break.",
    "warning",
    function () {
      globalNotify("Repartition started", "Running REBUILD TYPE " + typeName + " WITH repartition = true ...", "info");
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/command/" + encodeDatabaseName(database),
          data: JSON.stringify({
            language: "sql",
            command: "REBUILD TYPE " + quoteSqlName(typeName) + " WITH repartition = true",
            serializer: "record",
          }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          let moved = 0;
          let rebuilt = 0;
          let warning = null;
          if (data && data.result && data.result.length > 0) {
            moved = data.result[0].recordsMoved || 0;
            rebuilt = data.result[0].recordsRebuilt || 0;
            warning = data.result[0].warning;
          }
          // A warning says what is left to do, for example that the partitioning changed again while the rebuild ran
          globalNotify(warning ? "Repartition not complete" : "Repartition complete",
            "Type " + typeName + ": " + rebuilt + " records walked, " + moved + " moved." + (warning ? " " + warning : ""),
            warning ? "warning" : "success");
          // Reload the schema and re-render the type detail so the warning banner clears.
          displaySchema(function () { showTypeDetail(typeName); });
        })
        .fail(function (jqXHR) {
          globalNotifyError(jqXHR.responseText);
        });
    },
    null
  );
}

function dropType(typeName) {
  let database = getCurrentDatabase();
  if (database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  globalConfirm(
    "Drop type",
    "Are you sure you want to drop the type<br><b>" + escapeHtml(typeName) + "</b>?<br>WARNING: The operation cannot be undone.",
    "warning",
    function () {
      globalPrompt(
        "Confirm drop type",
        "Type the type name to confirm:<br><b>" + escapeHtml(typeName) + "</b>" +
        "<input type='text' id='dropTypeConfirmInput' class='form-control mt-2' placeholder='Type name'>",
        "Drop",
        function (values) {
          var typed = values["dropTypeConfirmInput"] || "";
          if (typed !== typeName) {
            globalNotify("Drop cancelled", "Type name does not match.", "warning");
            return;
          }
          jQuery
            .ajax({
              type: "POST",
              url: "api/v1/command/" + encodeDatabaseName(database),
              data: JSON.stringify({
                language: "sql",
                command: "drop type " + quoteSqlName(typeName) + " unsafe",
                serializer: "record",
              }),
              beforeSend: function (xhr) {
                xhr.setRequestHeader("Authorization", globalCredentials);
              },
            })
            .done(function (data) {
              $("#dbTypeDetail").html("");
              updateDatabases();
            })
            .fail(function (jqXHR, textStatus, errorThrown) {
              globalNotifyError(jqXHR.responseText);
            });
        },
      );
    },
  );
}

function collectTypeProperties(typeName) {
  let props = [];
  let visited = {};

  function collect(name) {
    if (visited[name]) return;
    visited[name] = true;
    let type = findTypeInResult(name, window._schemaTypes || []);
    if (!type) return;
    for (let k in type.properties) {
      let p = type.properties[k];
      if (!props.find(function (x) { return x.name == p.name; }))
        props.push({ name: p.name, type: p.type || "" });
    }
    for (let ptidx in type.parentTypes)
      if (type.parentTypes[ptidx] != "")
        collect(type.parentTypes[ptidx]);
  }
  collect(typeName);
  return props;
}

function refreshSchemaAndShowType(typeName) {
  fetchSchemaTypes(function (types) {
    let subTypes = {};
    for (let i in types) {
      let t = types[i];
      for (let ptidx in t.parentTypes) {
        let pt = t.parentTypes[ptidx];
        if (subTypes[pt] == null) subTypes[pt] = [];
        subTypes[pt].push(t.name);
      }
    }
    window._schemaSubTypes = subTypes;
    window._schemaTypes = types;
    showTypeDetail(typeName);
  });
}

/**
 * Assembles the CREATE PROPERTY statement of the "Add Property" dialog. Pure function: it takes the already collected
 * dialog values so the emitted SQL can be unit tested without a browser.
 *
 * The regular expression is a SQL string literal, so it goes through quoteSqlString(): a backslash (`\d+`, `\.`) is the
 * escape character of a SQL literal and a quote is escaped with a backslash, not doubled; written raw, `\d+` is refused
 * as a syntax error and `a''b` is read as two literals. "Of Type" is a type name (a user type can hold a space or a dot),
 * so it is quoted like every other name. The two fields exist in the dialog only for some property types and are read
 * only for those: a value typed before the type was switched away is not part of the declaration.
 *
 * @param opts {object} typeName, name, type (BOOLEAN, STRING, LIST, ...), ofType, defaultVal, regexp, min, max (the SQL
 *   text of each, as typed), mandatory, notNull, hidden, readOnly, external, ifNotExists (booleans), compression
 *   ("none", "auto", "fast" or "max")
 * @return {string} the SQL command
 */
function buildCreatePropertyCommand(opts) {
  let command = "CREATE PROPERTY " + quoteSqlName(opts.typeName) + "." + quoteSqlName(opts.name);
  if (opts.ifNotExists) command += " IF NOT EXISTS";
  command += " " + opts.type;

  let hasOfType = opts.type == "LIST" || opts.type == "MAP" || opts.type == "LINK" || opts.type == "EMBEDDED";
  if (hasOfType && opts.ofType != "") command += " OF " + quoteSqlName(opts.ofType);

  let constraints = [];
  if (opts.mandatory) constraints.push("MANDATORY true");
  if (opts.notNull) constraints.push("NOTNULL true");
  if (opts.hidden) constraints.push("HIDDEN true");
  if (opts.readOnly) constraints.push("READONLY true");
  if (opts.external) constraints.push("EXTERNAL true");
  if (opts.external && opts.compression && opts.compression !== "none") constraints.push("COMPRESSION " + quoteSqlString(opts.compression));
  if (opts.defaultVal != "") constraints.push("DEFAULT " + opts.defaultVal);
  if (opts.min != "") constraints.push("MIN " + opts.min);
  if (opts.max != "") constraints.push("MAX " + opts.max);
  if (opts.type == "STRING" && opts.regexp != "") constraints.push("REGEXP " + quoteSqlString(opts.regexp));
  if (constraints.length > 0) command += " (" + constraints.join(", ") + ")";

  return command;
}

function createProperty(typeName) {
  let database = getCurrentDatabase();
  if (database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  let allTypes = [
    "BOOLEAN", "INTEGER", "SHORT", "LONG", "FLOAT", "DOUBLE", "BYTE",
    "STRING", "BINARY", "DATE", "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS",
    "DECIMAL", "LIST", "MAP", "LINK", "EMBEDDED",
    "ARRAY_OF_SHORTS", "ARRAY_OF_INTEGERS", "ARRAY_OF_LONGS", "ARRAY_OF_FLOATS", "ARRAY_OF_DOUBLES"
  ];

  let linkedTypes = [
    "BOOLEAN", "INTEGER", "SHORT", "LONG", "FLOAT", "DOUBLE", "BYTE",
    "STRING", "BINARY", "DATE", "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS",
    "DECIMAL", "LINK", "EMBEDDED"
  ];
  if (window._schemaTypes) {
    for (let i in window._schemaTypes)
      linkedTypes.push(window._schemaTypes[i].name);
  }

  var dlg = document.getElementById("globalModalDialog");
  dlg.classList.add("modal-lg");
  var modalEl = document.getElementById("globalModal");
  modalEl.addEventListener("hidden.bs.modal", function restorePropSize() {
    dlg.classList.remove("modal-lg");
    modalEl.removeEventListener("hidden.bs.modal", restorePropSize);
  });

  let html = "";

  html += "<label for='inputCreatePropName'>Property name <span style='color:#dc3545'>*</span></label>";
  html += "<input class='form-control mt-1 mb-3' id='inputCreatePropName' placeholder='e.g. myProperty'>";

  html += "<label for='inputCreatePropType'>Type <span style='color:#dc3545'>*</span></label>";
  html += "<select class='form-select mt-1 mb-3' id='inputCreatePropType'>";
  for (let i = 0; i < allTypes.length; i++)
    html += "<option value='" + allTypes[i] + "'" + (allTypes[i] == "STRING" ? " selected" : "") + ">" + allTypes[i] + "</option>";
  html += "</select>";

  html += "<div id='createPropOfTypeRow' style='display:none;'>";
  html += "<label for='inputCreatePropOfType'>Of Type <small class='text-muted'>(element / linked type)</small></label>";
  html += "<input class='form-control mt-1 mb-3' id='inputCreatePropOfType' list='createPropOfTypeList' placeholder='e.g. STRING'>";
  html += "<datalist id='createPropOfTypeList'>";
  for (let i = 0; i < linkedTypes.length; i++)
    html += "<option value='" + escapeHtml(linkedTypes[i]) + "'>";
  html += "</datalist>";
  html += "</div>";

  html += "<div class='row mb-3'>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreatePropDefault'>Default value</label>";
  html += "<input class='form-control mt-1' id='inputCreatePropDefault' placeholder='(none)'>";
  html += "</div>";
  html += "<div class='col-6' id='createPropRegexpRow'>";
  html += "<label for='inputCreatePropRegexp'>Regexp</label>";
  html += "<input class='form-control mt-1' id='inputCreatePropRegexp' placeholder='e.g. [A-Za-z0-9]+'>";
  html += "</div>";
  html += "</div>";

  html += "<div class='row mb-3'>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreatePropMin'>Min</label>";
  html += "<input class='form-control mt-1' id='inputCreatePropMin' placeholder='(none)'>";
  html += "</div>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreatePropMax'>Max</label>";
  html += "<input class='form-control mt-1' id='inputCreatePropMax' placeholder='(none)'>";
  html += "</div>";
  html += "</div>";

  html += "<div class='d-flex flex-wrap gap-3'>";
  html += "<div class='form-check'><input class='form-check-input' type='checkbox' id='inputCreatePropMandatory'><label class='form-check-label' for='inputCreatePropMandatory'>Mandatory</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='checkbox' id='inputCreatePropNotNull'><label class='form-check-label' for='inputCreatePropNotNull'>Not Null</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='checkbox' id='inputCreatePropHidden'><label class='form-check-label' for='inputCreatePropHidden'>Hidden</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='checkbox' id='inputCreatePropReadOnly'><label class='form-check-label' for='inputCreatePropReadOnly'>Read Only</label></div>";
  html += "<div class='form-check' title='Store the value in a paired external bucket instead of inline. Useful for large payloads (vectors, big strings, embedded JSON) so the primary bucket stays cache-dense for traversal.'><input class='form-check-input' type='checkbox' id='inputCreatePropExternal'><label class='form-check-label' for='inputCreatePropExternal'>External</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='checkbox' id='inputCreatePropIfNotExists'><label class='form-check-label' for='inputCreatePropIfNotExists'>If not exists</label></div>";
  html += "</div>";
  // Compression policy for EXTERNAL properties. Hidden by default; revealed when External is ticked.
  html += "<div class='row mb-3 mt-2' id='createPropCompressionRow' style='display:none;'>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreatePropCompression'>External compression</label>";
  html += "<select class='form-select mt-1' id='inputCreatePropCompression' title='fast: LZ4 fast encoder (default win-rate). max: LZ4 HC (~10pp smaller, slower writes; same read speed). auto: try fast, skip if no win. none: store raw.'>";
  html += "<option value='none' selected>none (default)</option>";
  html += "<option value='auto'>auto (try fast, skip if no win)</option>";
  html += "<option value='fast'>fast (LZ4)</option>";
  html += "<option value='max'>max (LZ4 HC)</option>";
  html += "</select>";
  html += "</div></div>";

  globalPrompt("Add Property to " + typeName, html, "Create", function () {
    let name = $("#inputCreatePropName").val().trim();
    if (name == "") {
      globalNotify("Error", "Property name is required", "danger");
      return;
    }

    let type = $("#inputCreatePropType").val();
    let ofType = $("#inputCreatePropOfType").val().trim();
    let defaultVal = $("#inputCreatePropDefault").val().trim();
    let regexp = $("#inputCreatePropRegexp").val().trim();
    let min = $("#inputCreatePropMin").val().trim();
    let max = $("#inputCreatePropMax").val().trim();
    let mandatory = $("#inputCreatePropMandatory").prop("checked");
    let notNull = $("#inputCreatePropNotNull").prop("checked");
    let hidden = $("#inputCreatePropHidden").prop("checked");
    let readOnly = $("#inputCreatePropReadOnly").prop("checked");
    let external = $("#inputCreatePropExternal").prop("checked");
    let compression = $("#inputCreatePropCompression").val();
    let ifNotExists = $("#inputCreatePropIfNotExists").prop("checked");

    let command = buildCreatePropertyCommand({
      typeName: typeName,
      name: name,
      type: type,
      ofType: ofType,
      defaultVal: defaultVal,
      regexp: regexp,
      min: min,
      max: max,
      mandatory: mandatory,
      notNull: notNull,
      hidden: hidden,
      readOnly: readOnly,
      external: external,
      compression: compression,
      ifNotExists: ifNotExists,
    });

    jQuery.ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({ language: "sql", command: command, serializer: "record" }),
      beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); }
    }).done(function (data) {
      globalNotify("Success", "Property '" + name + "' created on '" + typeName + "'", "success");
      refreshSchemaAndShowType(typeName);
    }).fail(function (jqXHR) {
      globalNotifyError(jqXHR.responseText);
    });
  });

  setTimeout(function () {
    function updatePropVisibility() {
      let sel = $("#inputCreatePropType").val();
      if (sel == "LIST" || sel == "MAP" || sel == "LINK" || sel == "EMBEDDED")
        $("#createPropOfTypeRow").show();
      else
        $("#createPropOfTypeRow").hide();
      if (sel == "STRING")
        $("#createPropRegexpRow").show();
      else
        $("#createPropRegexpRow").hide();
    }
    function updateCompressionVisibility() {
      // Compression policy is meaningful only for EXTERNAL properties.
      if ($("#inputCreatePropExternal").prop("checked"))
        $("#createPropCompressionRow").show();
      else
        $("#createPropCompressionRow").hide();
    }
    $("#inputCreatePropType").on("change", updatePropVisibility);
    $("#inputCreatePropExternal").on("change", updateCompressionVisibility);
    updatePropVisibility();
    updateCompressionVisibility();
  }, 100);
}

/**
 * Validates the values collected from the "Add Index" dialog before any SQL is assembled.
 * Kept free of DOM/jQuery access so it can be unit tested (studio/test/create-index-command.test.js).
 *
 * @param opts {object} see buildCreateIndexCommand()
 * @return {string|null} the error to show, or null when the input is usable
 */
function validateCreateIndexOptions(opts) {
  let properties = opts.properties || [];

  // The algorithm-specific arity rules come first, so an LSM_VECTOR or LSM_SPARSE_VECTOR submitted with
  // no property at all gets the message that names its own rule rather than the generic one.
  if (opts.algorithm == "LSM_SPARSE_VECTOR" && properties.length != 2)
    return "LSM_SPARSE_VECTOR requires both an indices property and a weights property";

  if (opts.algorithm == "LSM_VECTOR" && properties.length != 1) return "LSM_VECTOR requires exactly one property";

  if (properties.length == 0) return "At least one property is required";

  if (opts.algorithm == "LSM_VECTOR") {
    // The engine has no usable default for the vector width: it compares every candidate vector
    // length against it, so an index created without it never indexes anything (issue #5607).
    let dimensions = opts.metadata == null ? null : opts.metadata.dimensions;
    if (!(dimensions > 0)) return "Dimensions is required for LSM_VECTOR: the number of components of each vector";
  }

  return null;
}

/**
 * Whether the sorted build (METADATA buildMode SORTED) can be requested for an algorithm. The engine accepts
 * it only on UNIQUE / NOTUNIQUE indexes, which are the LSM_TREE algorithm, and refuses it on every other one.
 */
function supportsSortedBuild(algorithm) {
  return algorithm == "LSM_TREE";
}

/**
 * Assembles the CREATE INDEX statement for the "Add Index" dialog. Pure function: it takes the
 * already collected dialog values so the emitted SQL can be unit tested without a browser.
 *
 * @param opts {object} with:
 *   typeName {string}     the type the index is created on
 *   algorithm {string}    LSM_TREE | HASH | FULL_TEXT | LSM_VECTOR | LSM_SPARSE_VECTOR
 *   properties {string[]} the indexed property names, in order
 *   unique {boolean}      LSM_TREE / HASH only
 *   nullStrategy {string} LSM_TREE / HASH only, "" for the server default
 *   buildMode {string}    LSM_TREE only, "SORTED" for the sorted bulk build, "" for the server default
 *   ifNotExists {boolean} emit IF NOT EXISTS
 *   metadata {object}     METADATA payload, omitted when null or empty
 * @return {string} the SQL command
 */
function buildCreateIndexCommand(opts) {
  let algorithm = opts.algorithm;

  let indexTypeSql;
  if (algorithm == "LSM_TREE") indexTypeSql = opts.unique ? "UNIQUE" : "NOTUNIQUE";
  else if (algorithm == "HASH") indexTypeSql = opts.unique ? "UNIQUE_HASH" : "NOTUNIQUE_HASH";
  else indexTypeSql = algorithm;

  let command = "CREATE INDEX";
  if (opts.ifNotExists) command += " IF NOT EXISTS";
  command += " ON " + quoteSqlName(opts.typeName) + " (";
  command += opts.properties
    .map(function (p) {
      return quoteSqlName(p);
    })
    .join(", ");
  command += ") " + indexTypeSql;

  if ((algorithm == "LSM_TREE" || algorithm == "HASH") && opts.nullStrategy) command += " NULL_STRATEGY " + opts.nullStrategy;

  let metadata = opts.metadata;
  if (opts.buildMode == "SORTED" && supportsSortedBuild(algorithm)) metadata = Object.assign({}, metadata, { buildMode: "SORTED" });

  if (metadata != null && Object.keys(metadata).length > 0) command += " METADATA " + JSON.stringify(metadata);

  return command;
}

function createIndex(typeName) {
  let database = getCurrentDatabase();
  if (database == "") {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  let properties = collectTypeProperties(typeName);

  let vectorProps = properties.filter(function (p) {
    return p.type == "ARRAY_OF_FLOATS" || p.type == "ARRAY_OF_DOUBLES" ||
           p.type == "Float[]" || p.type == "Double[]";
  });
  let sparseIntProps = properties.filter(function (p) {
    return p.type == "ARRAY_OF_INTEGERS" || p.type == "Integer[]";
  });
  let sparseFloatProps = properties.filter(function (p) {
    return p.type == "ARRAY_OF_FLOATS" || p.type == "Float[]";
  });

  let html = "";

  // Normal properties (LSM_TREE / FULL_TEXT)
  html += "<div id='createIdxPropsNormal'>";
  html += "<label>Properties <span style='color:#dc3545'>*</span></label>";
  if (properties.length > 0) {
    html += "<small class='text-muted d-block mt-1'>Hold Ctrl/Cmd to select multiple for a composite index.</small>";
    html += "<select class='form-select mt-1 mb-3' id='inputCreateIdxProps' multiple style='height:auto;min-height:60px;max-height:140px;'>";
    for (let i = 0; i < properties.length; i++)
      html += "<option value='" + escapeHtml(properties[i].name) + "'>" + escapeHtml(properties[i].name) + " <small>(" + escapeHtml(properties[i].type) + ")</small></option>";
    html += "</select>";
  } else {
    html += "<input class='form-control mt-1 mb-3' id='inputCreateIdxPropsText' placeholder='Property names, comma-separated (e.g. name, age)'>";
  }
  html += "</div>";

  // Vector property (LSM_VECTOR only - single property of type ARRAY_OF_FLOATS or ARRAY_OF_DOUBLES)
  html += "<div id='createIdxPropsVector' style='display:none;'>";
  html += "<label>Property <span style='color:#dc3545'>*</span></label>";
  html += "<small class='text-muted d-block mt-1'>LSM_VECTOR requires exactly one property of type ARRAY_OF_FLOATS or ARRAY_OF_DOUBLES.</small>";
  if (vectorProps.length > 0) {
    html += "<select class='form-select mt-1 mb-3' id='inputCreateIdxPropsVector'>";
    for (let i = 0; i < vectorProps.length; i++)
      html += "<option value='" + escapeHtml(vectorProps[i].name) + "'>" + escapeHtml(vectorProps[i].name) + " (" + escapeHtml(vectorProps[i].type) + ")</option>";
    html += "</select>";
  } else {
    html += "<input class='form-control mt-1 mb-3' id='inputCreateIdxPropsVectorText' placeholder='Property name (ARRAY_OF_FLOATS or ARRAY_OF_DOUBLES)'>";
  }
  // The engine refuses an LSM_VECTOR index without a METADATA clause carrying 'dimensions', so the
  // dialog has to collect it. The remaining knobs default server-side; they are pre-filled with the
  // same defaults and always sent, which keeps the generated DDL self-documenting (issue #5607).
  html += "<div class='row mb-3'>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreateIdxVectorDimensions'>Dimensions <span style='color:#dc3545'>*</span></label>";
  html += "<input type='number' min='1' class='form-control mt-1' id='inputCreateIdxVectorDimensions' placeholder='e.g. 384'>";
  html += "<small class='text-muted'>Number of components of each vector.</small>";
  html += "</div>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreateIdxVectorSimilarity'>Similarity</label>";
  html += "<select class='form-select mt-1' id='inputCreateIdxVectorSimilarity'>";
  html += "<option value='COSINE' selected>COSINE (default)</option>";
  html += "<option value='DOT_PRODUCT'>DOT_PRODUCT</option>";
  html += "<option value='EUCLIDEAN'>EUCLIDEAN</option>";
  html += "</select>";
  html += "</div>";
  html += "</div>";
  html += "<div class='row mb-3'>";
  html += "<div class='col-4'>";
  html += "<label for='inputCreateIdxVectorMaxConnections'>Max connections</label>";
  html += "<input type='number' min='1' class='form-control mt-1' id='inputCreateIdxVectorMaxConnections' value='32'>";
  html += "</div>";
  html += "<div class='col-4'>";
  html += "<label for='inputCreateIdxVectorBeamWidth'>Beam width</label>";
  html += "<input type='number' min='1' class='form-control mt-1' id='inputCreateIdxVectorBeamWidth' value='100'>";
  html += "</div>";
  html += "<div class='col-4'>";
  html += "<label for='inputCreateIdxVectorQuantization'>Quantization</label>";
  html += "<select class='form-select mt-1' id='inputCreateIdxVectorQuantization'>";
  html += "<option value='' selected>NONE (default)</option>";
  html += "<option value='INT8'>INT8</option>";
  html += "<option value='BINARY'>BINARY</option>";
  html += "<option value='PRODUCT'>PRODUCT</option>";
  html += "</select>";
  html += "</div>";
  html += "</div>";
  html += "</div>";

  // Sparse vector properties (LSM_SPARSE_VECTOR - parallel ARRAY_OF_INTEGERS + ARRAY_OF_FLOATS)
  html += "<div id='createIdxPropsSparse' style='display:none;'>";
  html += "<small class='text-muted d-block mb-2'>LSM_SPARSE_VECTOR requires two parallel array properties: dimension ids (ARRAY_OF_INTEGERS) and matching weights (ARRAY_OF_FLOATS).</small>";
  html += "<div class='row mb-3'>";
  html += "<div class='col-6'>";
  html += "<label>Indices property <span style='color:#dc3545'>*</span></label>";
  if (sparseIntProps.length > 0) {
    html += "<select class='form-select mt-1' id='inputCreateIdxPropsSparseIdx'>";
    for (let i = 0; i < sparseIntProps.length; i++)
      html += "<option value='" + escapeHtml(sparseIntProps[i].name) + "'>" + escapeHtml(sparseIntProps[i].name) + " (" + escapeHtml(sparseIntProps[i].type) + ")</option>";
    html += "</select>";
  } else {
    html += "<input class='form-control mt-1' id='inputCreateIdxPropsSparseIdxText' placeholder='ARRAY_OF_INTEGERS property name'>";
  }
  html += "</div>";
  html += "<div class='col-6'>";
  html += "<label>Weights property <span style='color:#dc3545'>*</span></label>";
  if (sparseFloatProps.length > 0) {
    html += "<select class='form-select mt-1' id='inputCreateIdxPropsSparseWeights'>";
    for (let i = 0; i < sparseFloatProps.length; i++)
      html += "<option value='" + escapeHtml(sparseFloatProps[i].name) + "'>" + escapeHtml(sparseFloatProps[i].name) + " (" + escapeHtml(sparseFloatProps[i].type) + ")</option>";
    html += "</select>";
  } else {
    html += "<input class='form-control mt-1' id='inputCreateIdxPropsSparseWeightsText' placeholder='ARRAY_OF_FLOATS property name'>";
  }
  html += "</div>";
  html += "</div>";
  html += "<div class='row mb-3'>";
  html += "<div class='col-4'>";
  html += "<label>Dimensions <small class='text-muted'>(optional)</small></label>";
  html += "<input type='number' min='1' class='form-control mt-1' id='inputCreateIdxSparseDimensions' placeholder='e.g. 105000'>";
  html += "</div>";
  html += "<div class='col-4'>";
  html += "<label>Modifier <small class='text-muted'>(optional)</small></label>";
  html += "<select class='form-select mt-1' id='inputCreateIdxSparseModifier'>";
  html += "<option value='' selected>NONE (default)</option>";
  html += "<option value='IDF'>IDF - inverse document frequency</option>";
  html += "</select>";
  html += "</div>";
  html += "<div class='col-4'>";
  html += "<label>Weight quantization <small class='text-muted'>(optional)</small></label>";
  html += "<select class='form-select mt-1' id='inputCreateIdxSparseWeightQuantization'>";
  html += "<option value='' selected>INT8 (default)</option>";
  html += "<option value='FP16'>FP16</option>";
  html += "<option value='FP32'>FP32 - exact scoring</option>";
  html += "</select>";
  html += "</div>";
  html += "</div>";
  html += "<div class='row mb-3'>";
  html += "<div class='col-4'>";
  html += "<label>Rescore oversample <small class='text-muted'>(optional)</small></label>";
  html += "<input type='number' min='0' max='100' class='form-control mt-1' id='inputCreateIdxSparseRescoreOversample' placeholder='2 (INT8/FP16), 0 = off'>";
  html += "</div>";
  html += "</div>";
  html += "</div>";

  html += "<label for='inputCreateIdxAlgorithm'>Index Algorithm <span style='color:#dc3545'>*</span></label>";
  html += "<select class='form-select mt-1 mb-3' id='inputCreateIdxAlgorithm'>";
  html += "<option value='LSM_TREE' selected>LSM_TREE - default, supports range queries</option>";
  html += "<option value='HASH'>HASH - O(1) equality lookups, no range queries</option>";
  html += "<option value='FULL_TEXT'>FULL_TEXT - full-text search index</option>";
  html += "<option value='LSM_VECTOR'>LSM_VECTOR - dense vector / embedding similarity index</option>";
  html += "<option value='LSM_SPARSE_VECTOR'>LSM_SPARSE_VECTOR - sparse vector (SPLADE / BM25-style) inverted index</option>";
  html += "</select>";

  html += "<div id='createIdxLsmOptions'>";
  html += "<div class='row mb-3'>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreateIdxNullStrategy'>Null Strategy <small class='text-muted'>(optional)</small></label>";
  html += "<select class='form-select mt-1' id='inputCreateIdxNullStrategy'>";
  html += "<option value='' selected>(default)</option>";
  html += "<option value='SKIP'>SKIP — skip null values</option>";
  html += "<option value='INDEX'>INDEX — index null values</option>";
  html += "</select>";
  html += "</div>";
  html += "<div class='col-6 d-flex align-items-end pb-1'>";
  html += "<div class='form-check'><input class='form-check-input' type='checkbox' id='inputCreateIdxUnique'><label class='form-check-label' for='inputCreateIdxUnique'>Unique</label></div>";
  html += "</div>";
  html += "</div>";
  html += "</div>";

  // The sorted build is an LSM_TREE (UNIQUE / NOTUNIQUE) feature: the engine refuses it for every other algorithm.
  html += "<div id='createIdxBuildMode' class='mb-3'>";
  html += "<label for='inputCreateIdxBuildMode'>Build Mode <small class='text-muted'>(optional)</small></label>";
  html += "<select class='form-select mt-1' id='inputCreateIdxBuildMode'>";
  html += "<option value='' selected>(default)</option>";
  html += "<option value='SORTED'>SORTED - sort the keys, then write the index pages in one pass</option>";
  html += "</select>";
  html += "<small class='text-muted'>Faster on types that already hold many records. Not supported on replicated databases.</small>";
  html += "</div>";

  html += "<div class='form-check'>";
  html += "<input class='form-check-input' type='checkbox' id='inputCreateIdxIfNotExists'>";
  html += "<label class='form-check-label' for='inputCreateIdxIfNotExists'>If not exists</label>";
  html += "</div>";

  globalPrompt("Add Index to " + typeName, html, "Create", function () {
    // Reads an integer from an input, returning null when it is empty or not a positive number.
    function positiveInt(selector) {
      let raw = $(selector).val();
      if (raw == null || raw === "") return null;
      let value = parseInt(raw, 10);
      return !isNaN(value) && value > 0 ? value : null;
    }

    let algorithm = $("#inputCreateIdxAlgorithm").val();
    let selectedProps = [];
    let metadata = null;
    if (algorithm == "LSM_VECTOR") {
      let vectorEl = document.getElementById("inputCreateIdxPropsVector");
      if (vectorEl) {
        let val = $("#inputCreateIdxPropsVector").val();
        if (val) selectedProps = [val];
      } else {
        let text = $("#inputCreateIdxPropsVectorText").val().trim();
        if (text != "") selectedProps = [text];
      }

      metadata = {};
      let dimensions = positiveInt("#inputCreateIdxVectorDimensions");
      if (dimensions != null) metadata.dimensions = dimensions;
      metadata.similarity = $("#inputCreateIdxVectorSimilarity").val();
      let maxConnections = positiveInt("#inputCreateIdxVectorMaxConnections");
      if (maxConnections != null) metadata.maxConnections = maxConnections;
      let beamWidth = positiveInt("#inputCreateIdxVectorBeamWidth");
      if (beamWidth != null) metadata.beamWidth = beamWidth;
      let quantization = $("#inputCreateIdxVectorQuantization").val();
      if (quantization) metadata.quantization = quantization;
    } else if (algorithm == "LSM_SPARSE_VECTOR") {
      let idxEl = document.getElementById("inputCreateIdxPropsSparseIdx");
      let idxName = idxEl ? $("#inputCreateIdxPropsSparseIdx").val() : $("#inputCreateIdxPropsSparseIdxText").val().trim();
      let wEl = document.getElementById("inputCreateIdxPropsSparseWeights");
      let wName = wEl ? $("#inputCreateIdxPropsSparseWeights").val() : $("#inputCreateIdxPropsSparseWeightsText").val().trim();
      if (idxName && wName) selectedProps = [idxName, wName];

      metadata = {};
      let dimensions = positiveInt("#inputCreateIdxSparseDimensions");
      if (dimensions != null) metadata.dimensions = dimensions;
      let modifier = $("#inputCreateIdxSparseModifier").val();
      if (modifier) metadata.modifier = modifier;
      let weightQuantization = $("#inputCreateIdxSparseWeightQuantization").val();
      if (weightQuantization) metadata.weightQuantization = weightQuantization;
      let rescoreRaw = $("#inputCreateIdxSparseRescoreOversample").val();
      if (rescoreRaw != null && rescoreRaw !== "") {
        let rescoreOversample = Number(rescoreRaw);
        if (!Number.isInteger(rescoreOversample) || rescoreOversample < 0 || rescoreOversample > 100) {
          globalNotify("Error", "Rescore oversample must be between 0 and 100", "danger");
          return;
        }
        metadata.rescoreOversample = rescoreOversample;
      }
    } else {
      let multiEl = document.getElementById("inputCreateIdxProps");
      if (multiEl) {
        let vals = $("#inputCreateIdxProps").val();
        if (vals && vals.length > 0) selectedProps = vals;
      } else {
        let text = $("#inputCreateIdxPropsText").val().trim();
        if (text != "")
          selectedProps = text.split(",").map(function (p) { return p.trim(); }).filter(function (p) { return p != ""; });
      }
    }

    let options = {
      typeName: typeName,
      algorithm: algorithm,
      properties: selectedProps,
      unique: $("#inputCreateIdxUnique").prop("checked"),
      nullStrategy: $("#inputCreateIdxNullStrategy").val(),
      buildMode: $("#inputCreateIdxBuildMode").val(),
      ifNotExists: $("#inputCreateIdxIfNotExists").prop("checked"),
      metadata: metadata
    };

    let error = validateCreateIndexOptions(options);
    if (error != null) {
      globalNotify("Error", error, "danger");
      return;
    }

    let command = buildCreateIndexCommand(options);

    jQuery.ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({ language: "sql", command: command, serializer: "record" }),
      beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); }
    }).done(function (data) {
      globalNotify("Success", "Index created on '" + typeName + "'", "success");
      refreshSchemaAndShowType(typeName);
    }).fail(function (jqXHR) {
      globalNotifyError(jqXHR.responseText);
    });
  });

  setTimeout(function () {
    function updateIdxVisibility() {
      let alg = $("#inputCreateIdxAlgorithm").val();
      if (alg == "LSM_VECTOR") {
        $("#createIdxPropsNormal").hide();
        $("#createIdxPropsVector").show();
        $("#createIdxPropsSparse").hide();
        $("#createIdxLsmOptions").hide();
        $("#createIdxBuildMode").hide();
      } else if (alg == "LSM_SPARSE_VECTOR") {
        $("#createIdxPropsNormal").hide();
        $("#createIdxPropsVector").hide();
        $("#createIdxPropsSparse").show();
        $("#createIdxLsmOptions").hide();
        $("#createIdxBuildMode").hide();
      } else {
        $("#createIdxPropsNormal").show();
        $("#createIdxPropsVector").hide();
        $("#createIdxPropsSparse").hide();
        $("#createIdxLsmOptions").toggle(alg == "LSM_TREE" || alg == "HASH");
        $("#createIdxBuildMode").toggle(supportsSortedBuild(alg));
      }
    }
    $("#inputCreateIdxAlgorithm").on("change", updateIdxVisibility);
  }, 100);
}

function validateTypeName(name) {
  if (name == null || name.trim() == "")
    return "Type name is required";
  if (name.indexOf(",") >= 0)
    return "Type name cannot contain commas";
  if (name.indexOf("`") >= 0)
    return "Type name cannot contain backticks";
  // Check uniqueness against existing types
  if (window._schemaTypes) {
    for (let i in window._schemaTypes)
      if (window._schemaTypes[i].name == name)
        return "A type named '" + name + "' already exists";
  }
  return null;
}

function createType(category) {
  let catLabel = category == "vertex" ? "Vertex" : (category == "edge" ? "Edge" : "Document");
  let sqlKeyword = category == "vertex" ? "VERTEX" : (category == "edge" ? "EDGE" : "DOCUMENT");

  // Collect existing types of the same category for the "Extends" multi-select
  let compatibleTypes = [];
  if (window._schemaTypes) {
    for (let i in window._schemaTypes) {
      let t = window._schemaTypes[i];
      if (t.type == category)
        compatibleTypes.push(t.name);
    }
    compatibleTypes.sort(function (a, b) { return a.localeCompare(b); });
  }

  let html = "<label for='inputCreateTypeName'>Type name <span style='color:#dc3545'>*</span></label>";
  html += "<input class='form-control mt-1' id='inputCreateTypeName' placeholder='e.g. My" + catLabel + "'>";
  html += "<div id='createTypeNameFeedback' style='font-size:0.78rem;min-height:20px;margin-bottom:8px;'></div>";

  // Extends multi-select
  html += "<label>Extends (optional, multiple selection)</label>";
  html += "<select class='form-select mt-1 mb-3' id='inputCreateTypeParents' multiple style='height:auto;min-height:38px;max-height:120px;'>";
  for (let i = 0; i < compatibleTypes.length; i++)
    html += "<option value='" + escapeHtml(compatibleTypes[i]) + "'>" + escapeHtml(compatibleTypes[i]) + "</option>";
  html += "</select>";
  if (compatibleTypes.length == 0)
    html += "<small class='text-muted' style='display:block;margin-top:-10px;margin-bottom:10px;'>No existing " + escapeHtml(catLabel.toLowerCase()) + " types to extend from.</small>";

  // Buckets + Page Size
  html += "<div class='row mb-2'>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreateTypeBuckets'>Buckets (optional)</label>";
  html += "<input class='form-control mt-1' id='inputCreateTypeBuckets' type='number' min='1' max='32' placeholder='default'>";
  html += "</div>";
  html += "<div class='col-6'>";
  html += "<label for='inputCreateTypePageSize'>Page Size (optional)</label>";
  html += "<input class='form-control mt-1' id='inputCreateTypePageSize' type='number' min='1' placeholder='default'>";
  html += "</div>";
  html += "</div>";

  // Partition-strategy hint (issue #4087 follow-up). Surfaced near the bucket count because that
  // is the field most directly tied to the partition-strategy decision: > 1 bucket is what makes
  // partitioning useful, and the strategy itself defaults to round-robin and is set post-create
  // via ALTER TYPE (Studio surfaces a stale-mapping banner + Run Repartition button on the type
  // detail panel when a later schema mutation invalidates an existing partition mapping). The
  // hint nudges the operator toward a partitioned strategy at schema-design time so the
  // optimisation is in place before data lands, instead of being noticed retroactively.
  html += "<div class='alert alert-info py-2 px-3 mb-3' style='font-size:0.82rem;'>";
  html += "<i class='fa fa-circle-info me-1'></i> ";
  html += "<strong>Tip:</strong> If your data is scoped by tenant, customer, region, or another high-cardinality identifier, ";
  html += "partition by that property (after creating the type and its properties) for query-time bucket pruning. ";
  html += "<a href='https://docs.arcadedb.com/arcadedb/concepts/basics#schema-design-101-bucket-strategy' target='_blank' rel='noopener noreferrer'>";
  html += "Schema design 101 <i class='fa fa-external-link-alt' style='font-size:0.75rem;'></i></a>";
  html += "</div>";

  // Options row
  html += "<div class='d-flex flex-wrap gap-3'>";

  // Unidirectional (edge only)
  if (category == "edge") {
    html += "<div class='form-check'>";
    html += "<input class='form-check-input' type='checkbox' id='inputCreateTypeUnidirectional'>";
    html += "<label class='form-check-label' for='inputCreateTypeUnidirectional'>Unidirectional</label>";
    html += "</div>";
  }

  // If not exists
  html += "<div class='form-check'>";
  html += "<input class='form-check-input' type='checkbox' id='inputCreateTypeIfNotExists'>";
  html += "<label class='form-check-label' for='inputCreateTypeIfNotExists'>If not exists</label>";
  html += "</div>";

  html += "</div>";

  globalPrompt("Create " + catLabel + " Type", html, "Create", function () {
    let name = $("#inputCreateTypeName").val().trim();
    let error = validateTypeName(name);
    if (error && !$("#inputCreateTypeIfNotExists").prop("checked")) {
      globalNotify("Error", error, "danger");
      return;
    }

    let command = "CREATE " + sqlKeyword + " TYPE " + quoteSqlName(name);

    if ($("#inputCreateTypeIfNotExists").prop("checked"))
      command += " IF NOT EXISTS";

    // Multiple parents
    let parents = $("#inputCreateTypeParents").val();
    if (parents && parents.length > 0)
      command += " EXTENDS " + parents.map(function (p) { return quoteSqlName(p); }).join(", ");

    let buckets = $("#inputCreateTypeBuckets").val();
    if (buckets && parseInt(buckets) > 0)
      command += " BUCKETS " + parseInt(buckets);

    let pageSize = $("#inputCreateTypePageSize").val();
    if (pageSize && parseInt(pageSize) > 0)
      command += " PAGESIZE " + parseInt(pageSize);

    if (category == "edge" && $("#inputCreateTypeUnidirectional").prop("checked"))
      command += " UNIDIRECTIONAL";

    let database = getCurrentDatabase();
    if (database == "") {
      globalNotify("Error", "Database not selected", "danger");
      return;
    }

    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/command/" + encodeDatabaseName(database),
        data: JSON.stringify({
          language: "sql",
          command: command,
          serializer: "record",
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        globalNotify("Success", catLabel + " type '" + name + "' created", "success");
        displaySchema();
      })
      .fail(function (jqXHR, textStatus, errorThrown) {
        globalNotifyError(jqXHR.responseText);
      });
  });

  // Wire up live validation on the name field
  setTimeout(function () {
    $("#inputCreateTypeName").on("input", function () {
      let name = $(this).val().trim();
      let feedback = $("#createTypeNameFeedback");
      if (name == "") {
        feedback.html("");
        $(this).removeClass("is-invalid is-valid");
        return;
      }
      let error = validateTypeName(name);
      if (error) {
        feedback.html("<span style='color:#dc3545;'><i class='fa fa-circle-exclamation'></i> " + escapeHtml(error) + "</span>");
        $(this).addClass("is-invalid").removeClass("is-valid");
      } else {
        feedback.html("<span style='color:#28a745;'><i class='fa fa-circle-check'></i> Name is available</span>");
        $(this).addClass("is-valid").removeClass("is-invalid");
      }
    });
  }, 200);
}

function createTimeSeriesType() {
  // Widen the modal for the TimeSeries form
  var dlg = document.getElementById("globalModalDialog");
  dlg.classList.add("modal-lg");
  var modalEl = document.getElementById("globalModal");
  modalEl.addEventListener("hidden.bs.modal", function restoreSize() {
    dlg.classList.remove("modal-lg");
    modalEl.removeEventListener("hidden.bs.modal", restoreSize);
  });

  let html = "<label for='tsCreateName'>Type Name <span style='color:#dc3545'>*</span></label>";
  html += "<input class='form-control mt-1' id='tsCreateName' placeholder='e.g. sensor_data'>";
  html += "<div id='tsCreateNameFeedback' style='font-size:0.78rem;min-height:20px;margin-bottom:8px;'></div>";

  html += "<label for='tsCreateTimestamp'>Timestamp Column Name <span style='color:#dc3545'>*</span></label>";
  html += "<input class='form-control mt-1 mb-3' id='tsCreateTimestamp' value='ts' placeholder='e.g. ts'>";

  // Tags section
  html += "<label>Tags <small class='text-muted'>(indexed metadata columns for filtering)</small></label>";
  html += "<div id='tsCreateTags' class='mb-2'></div>";
  html += "<button type='button' class='btn btn-sm btn-outline-secondary mb-3'" + studioAction("tsAddColumnRow", ["tsCreateTags", "TAG"]) + "><i class='fa fa-plus'></i> Add Tag</button>";

  // Fields section
  html += "<label>Fields <small class='text-muted'>(measurement value columns)</small></label>";
  html += "<div id='tsCreateFields' class='mb-2'></div>";
  html += "<button type='button' class='btn btn-sm btn-outline-secondary mb-3'" + studioAction("tsAddColumnRow", ["tsCreateFields", "FIELD"]) + "><i class='fa fa-plus'></i> Add Field</button>";

  // Advanced options
  html += "<div class='mt-2 mb-2'>";
  html += "<a href='#'" + studioAction("studioToggleById", ["tsAdvancedOptions"]) + " data-prevent-default style='font-size:0.85rem;'><i class='fa fa-cog'></i> Advanced Options</a>";
  html += "</div>";
  html += "<div id='tsAdvancedOptions' style='display:none;'>";

  html += "<div class='row mb-2'>";
  html += "<div class='col-4'>";
  html += "<label for='tsCreateShards'>Shards</label>";
  html += "<input class='form-control form-control-sm mt-1' id='tsCreateShards' type='number' min='1' max='64' placeholder='1'>";
  html += "</div>";
  html += "<div class='col-4'>";
  html += "<label for='tsCreateRetention'>Retention</label>";
  html += "<div class='d-flex gap-1 mt-1'>";
  html += "<input class='form-control form-control-sm' id='tsCreateRetention' type='number' min='0' placeholder='0' style='width:70px;'>";
  html += "<select class='form-select form-select-sm' id='tsCreateRetentionUnit' style='width:auto;'><option value='DAYS' selected>Days</option><option value='HOURS'>Hours</option><option value='MINUTES'>Minutes</option></select>";
  html += "</div>";
  html += "</div>";
  html += "<div class='col-4'>";
  html += "<label for='tsCreateCompaction'>Compaction Interval</label>";
  html += "<div class='d-flex gap-1 mt-1'>";
  html += "<input class='form-control form-control-sm' id='tsCreateCompaction' type='number' min='0' placeholder='0' style='width:70px;'>";
  html += "<select class='form-select form-select-sm' id='tsCreateCompactionUnit' style='width:auto;'><option value='HOURS' selected>Hours</option><option value='DAYS'>Days</option><option value='MINUTES'>Minutes</option></select>";
  html += "</div>";
  html += "</div>";
  html += "</div>";

  // If not exists
  html += "<div class='form-check mb-2'>";
  html += "<input class='form-check-input' type='checkbox' id='tsCreateIfNotExists'>";
  html += "<label class='form-check-label' for='tsCreateIfNotExists'>If not exists</label>";
  html += "</div>";
  html += "</div>";

  globalPrompt("Create TimeSeries Type", html, "Create", function () {
    let name = $("#tsCreateName").val().trim();
    let error = validateTypeName(name);
    if (error && !$("#tsCreateIfNotExists").prop("checked")) {
      globalNotify("Error", error, "danger");
      return;
    }

    let timestamp = $("#tsCreateTimestamp").val().trim();
    if (!timestamp) {
      globalNotify("Error", "Timestamp column name is required", "danger");
      return;
    }

    // Collect tags
    let tags = [];
    $("#tsCreateTags .ts-col-row").each(function () {
      let colName = $(this).find(".ts-col-name").val().trim();
      let colType = $(this).find(".ts-col-type").val();
      if (colName)
        tags.push(colName + " " + colType);
    });

    // Collect fields
    let fields = [];
    $("#tsCreateFields .ts-col-row").each(function () {
      let colName = $(this).find(".ts-col-name").val().trim();
      let colType = $(this).find(".ts-col-type").val();
      if (colName)
        fields.push(colName + " " + colType);
    });

    if (tags.length == 0 && fields.length == 0) {
      globalNotify("Error", "At least one tag or field is required", "danger");
      return;
    }

    let command = "CREATE TIMESERIES TYPE " + quoteSqlName(name);

    if ($("#tsCreateIfNotExists").prop("checked"))
      command += " IF NOT EXISTS";

    command += " TIMESTAMP " + timestamp;

    if (tags.length > 0)
      command += " TAGS (" + tags.join(", ") + ")";

    if (fields.length > 0)
      command += " FIELDS (" + fields.join(", ") + ")";

    let shards = $("#tsCreateShards").val();
    if (shards && parseInt(shards) > 0)
      command += " SHARDS " + parseInt(shards);

    let retention = $("#tsCreateRetention").val();
    if (retention && parseInt(retention) > 0)
      command += " RETENTION " + parseInt(retention) + " " + $("#tsCreateRetentionUnit").val();

    let compaction = $("#tsCreateCompaction").val();
    if (compaction && parseInt(compaction) > 0)
      command += " COMPACTION_INTERVAL " + parseInt(compaction) + " " + $("#tsCreateCompactionUnit").val();

    let database = getCurrentDatabase();
    if (!database) {
      globalNotify("Error", "Database not selected", "danger");
      return;
    }

    jQuery.ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({ language: "sql", command: command, serializer: "record" }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      }
    })
    .done(function (data) {
      globalNotify("Success", "TimeSeries type '" + name + "' created", "success");
      displaySchema();
    })
    .fail(function (jqXHR) {
      globalNotifyError(jqXHR.responseText);
    });
  });

  // Wire up live validation
  setTimeout(function () {
    $("#tsCreateName").on("input", function () {
      let name = $(this).val().trim();
      let feedback = $("#tsCreateNameFeedback");
      if (name == "") {
        feedback.html("");
        $(this).removeClass("is-invalid is-valid");
        return;
      }
      let error = validateTypeName(name);
      if (error) {
        feedback.html("<span style='color:#dc3545;'><i class='fa fa-circle-exclamation'></i> " + escapeHtml(error) + "</span>");
        $(this).addClass("is-invalid").removeClass("is-valid");
      } else {
        feedback.html("<span style='color:#28a745;'><i class='fa fa-circle-check'></i> Name is available</span>");
        $(this).addClass("is-valid").removeClass("is-invalid");
      }
    });

    // Add one default tag and one default field row
    tsAddColumnRow("tsCreateTags", "TAG");
    tsAddColumnRow("tsCreateFields", "FIELD");
  }, 200);
}

function tsAddColumnRow(containerId, role) {
  let typeOptions = role == "TAG"
    ? "<option value='STRING' selected>STRING</option><option value='INTEGER'>INTEGER</option><option value='LONG'>LONG</option>"
    : "<option value='DOUBLE' selected>DOUBLE</option><option value='LONG'>LONG</option><option value='FLOAT'>FLOAT</option><option value='INTEGER'>INTEGER</option><option value='STRING'>STRING</option>";

  let html = "<div class='d-flex gap-2 mb-1 ts-col-row'>";
  html += "<input class='form-control form-control-sm ts-col-name' placeholder='Column name' style='flex:2;'>";
  html += "<select class='form-select form-select-sm ts-col-type' style='flex:1;'>" + typeOptions + "</select>";
  html += "<button type='button' class='btn btn-sm btn-outline-danger'" + studioAction("studioRemoveClosest", [STUDIO_ARG_THIS, "ts-col-row"]) + "><i class='fa fa-times'></i></button>";
  html += "</div>";
  $("#" + containerId).append(html);
}

function formatTsDuration(ms) {
  if (ms <= 0) return "none";
  let days = ms / (24 * 60 * 60 * 1000);
  if (days >= 1 && days == Math.floor(days))
    return days + " day" + (days > 1 ? "s" : "");
  let hours = ms / (60 * 60 * 1000);
  if (hours >= 1 && hours == Math.floor(hours))
    return hours + " hour" + (hours > 1 ? "s" : "");
  let minutes = ms / (60 * 1000);
  if (minutes >= 1)
    return Math.round(minutes) + " min";
  let seconds = ms / 1000;
  return Math.round(seconds) + " sec";
}

function formatTsTimestamp(ms) {
  if (ms == null) return "—";
  try {
    return new Date(ms).toISOString().replace("T", " ").replace("Z", "");
  } catch (e) {
    return ms.toLocaleString();
  }
}

function getCurrentDatabase() {
  let db = $(".searchable-db-select").first().attr("data-selected");
  return db != null && db !== "" ? db.trim() : null;
}

function setCurrentDatabase(dbName) {
  selectDbInWidget(dbName);
  globalStorageSave("database.current", dbName);
}

function getQueryHistory() {
  let queryHistory = globalStorageLoad("database.query.history");
  if (queryHistory == null) queryHistory = [];
  else {
    try {
      queryHistory = JSON.parse(queryHistory);
    } catch (e) {
      // RESET HISTORY
      globalStorageSave("database.query.history", "[]");
      queryHistory = [];
    }
  }

  return queryHistory;
}

// Sidebar panel state
var sidebarPanelsLoaded = {};
var activeSidebarPanel = "overview";

function initSidebarPanels() {
  sidebarPanelsLoaded = { overview: true };
  activeSidebarPanel = "overview";

  // Restore collapsed state from localStorage. localStorage returns strings, so "false" must not count as collapsed.
  // With no saved choice, start collapsed on a narrow screen so the result pane gets the width (issue #15364).
  var savedCollapsed = globalStorageLoad("querySidebarCollapsed", null);
  var narrowScreen = window.matchMedia && window.matchMedia("(max-width: 768px)").matches;
  if (savedCollapsed === null)
    // the default only, set in both cases: not saved, and a wide login after a narrow one (no reload) opens it again
    applySidebarCollapsed(!!narrowScreen);
  else if (savedCollapsed === "true")
    toggleSidebarCollapsed(true);
  else
    // a saved "false" opens the panel, also when an earlier narrow login left it collapsed by default
    applySidebarCollapsed(false);
}

// A collapsed panel is only clipped to zero width: inert keeps its refresh button and filter field out of the tab order.
function applySidebarCollapsed(collapsed) {
  $("#querySidebar").toggleClass("collapsed", collapsed).prop("inert", collapsed);
}

function switchSidebarPanel(panelName) {
  // Toggle collapse if clicking the already-active panel
  if (panelName == activeSidebarPanel) {
    toggleSidebarCollapsed();
    return;
  }

  // Expand if collapsed
  var sidebar = $("#querySidebar");
  if (sidebar.hasClass("collapsed"))
    toggleSidebarCollapsed(false);

  $(".sidebar-panel").removeClass("active");
  $(".icon-sidebar-btn").removeClass("active");

  $("#sidebarPanel" + panelName.charAt(0).toUpperCase() + panelName.slice(1)).addClass("active");
  $(".icon-sidebar-btn[data-panel='" + panelName + "']").addClass("active");

  activeSidebarPanel = panelName;

  // Update header title and refresh button
  var titles = { overview: "Database Info", saved: "Saved Queries", history: "History", reference: "Reference", settings: "Settings" };
  $("#sidebarPanelTitle").text(titles[panelName] || panelName);

  // Show refresh button only for overview
  if (panelName == "overview")
    $("#sidebarRefreshBtn").show();
  else
    $("#sidebarRefreshBtn").hide();

  // Lazy-load panel content
  if (!sidebarPanelsLoaded[panelName]) {
    sidebarPanelsLoaded[panelName] = true;
    if (panelName == "saved") populateSavedQueriesPanel();
    else if (panelName == "history") populateHistoryPanel();
    else if (panelName == "reference") populateReferencePanel();
    else if (panelName == "settings") populateSettingsPanel();
  }
}

function toggleSidebarCollapsed(forceState) {
  var sidebar = $("#querySidebar");
  var collapsed = (forceState !== undefined) ? forceState : !sidebar.hasClass("collapsed");

  applySidebarCollapsed(collapsed);

  globalStorageSave("querySidebarCollapsed", collapsed);

  // Refresh CodeMirror after transition completes
  if (typeof editor !== "undefined" && editor != null)
    setTimeout(function() { editor.refresh(); }, 250);
}

function refreshActiveSidebarPanel() {
  if (activeSidebarPanel == "overview") {
    populateQuerySidebar();
  } else if (activeSidebarPanel == "history") {
    sidebarPanelsLoaded.history = true;
    populateHistoryPanel();
  }
}

// SETS THE QUERY LANGUAGE AND SWITCHES THE EDITOR'S SYNTAX MODE WITH IT: SETTING THE DROPDOWN ALONE LEFT A CYPHER QUERY
// HIGHLIGHTED AS SQL (AND VICE VERSA), BECAUSE A PROGRAMMATIC .val() DOES NOT FIRE THE DROPDOWN'S change HANDLER
function setEditorLanguage(language) {
  $("#inputLanguage").val(language);
  editor.setOption("mode", getEditorMode());
  vecLanguageChanged();
  chartLanguageChanged();
}

// --- Saved Queries ---

function getSavedQueries() {
  let raw = globalStorageLoad("database.saved.queries");
  if (raw == null) return [];
  try { return JSON.parse(raw); } catch (e) { return []; }
}

function storeSavedQueries(arr) {
  globalStorageSave("database.saved.queries", JSON.stringify(arr));
}

function populateSavedQueriesPanel() {
  let container = $("#sidebarPanelSaved");
  let queries = getSavedQueries();

  let html = "<div class='sidebar-action-bar'>";
  html += "<span style='font-size:0.75rem;color:#777;'>" + queries.length + " saved</span>";
  html += "</div>";

  if (queries.length == 0) {
    html += "<div class='sidebar-empty'><i class='fa fa-bookmark' style='font-size:1.5rem;color:#ccc !important;margin-bottom:8px;display:block'></i>No saved queries yet.<br><small>Use the <i class='fa fa-bookmark'></i> button in the editor to save a query.</small></div>";
    container.html(html);
    return;
  }

  for (let i = 0; i < queries.length; i++) {
    let q = queries[i];
    let name = escapeHtml(q.name);
    let cmd = escapeHtml(q.c || "");
    let lang = escapeHtml(q.l || "sql");
    // A CLICK ONLY LOADS THE QUERY, SO IT CAN BE EDITED BEFORE RUNNING IT; RUNNING IS THE EXPLICIT PLAY BUTTON (ISSUE #7049).
    // THE NAME, RUN AND DELETE CONTROLS ARE REAL BUTTONS SO THEY ARE REACHABLE WITH TAB AND TRIGGERED WITH ENTER/SPACE (ISSUE #8740).
    // THE NAME BUTTON HAS NO HANDLER OF ITS OWN: THE CLICK A KEYBOARD ACTIVATION DISPATCHES BUBBLES INTO THE ENTRY'S LOAD
    html += "<div class='saved-query-entry' title='Click to load into the editor'" + studioAction("loadSavedQuery", [i]) + ">";
    html += "<div class='saved-query-name'><button type='button' class='saved-query-load' aria-label='Load saved query " + name + " (" + lang + ") into the editor'>" + name + "<span class='saved-query-lang'>" + lang + "</span></button>";
    html += "<span class='saved-query-actions'>";
    html += "<button type='button' class='saved-query-run'" + studioAction("executeSavedQuery", [i]) + " data-stop-propagation title='Run' aria-label='Run saved query " + name + "'><i class='fa fa-play' aria-hidden='true'></i></button>";
    html += "<button type='button' class='saved-query-delete'" + studioAction("deleteSavedQuery", [i]) + " data-stop-propagation title='Delete' aria-label='Delete saved query " + name + "'><i class='fa fa-times' aria-hidden='true'></i></button>";
    html += "</span></div>";
    html += "<div class='saved-query-preview'>" + cmd + "</div>";
    html += "</div>";
  }

  container.html(html);
}

function saveCurrentQuery() {
  let command = editor.getValue();
  let language = $("#inputLanguage").val();
  let database = getCurrentDatabase();

  if (!command || command.trim() == "") {
    globalNotify("Save Query", "Editor is empty - write a query first.", "warning");
    return;
  }

  let html = "<label>Query name</label>" +
    "<input class='form-control mt-2' id='inputSaveQueryName' placeholder='e.g. Get all users' " +
    "data-enter-click='globalModalConfirmBtn'>";

  globalPrompt("Save Query", html, "Save", function() {
    let name = $("#inputSaveQueryName").val();
    if (!name || name.trim() == "") {
      globalNotify("Error", "Please enter a name", "warning");
      return;
    }
    let queries = getSavedQueries();
    queries.unshift({ name: name.trim(), l: language, c: command, d: database });
    storeSavedQueries(queries);
    populateSavedQueriesPanel();
    queryTabMarkClean();
    globalNotify("Saved", "Query saved as '" + name.trim() + "'", "success");
  });
}

function loadSavedQuery(index) {
  let queries = getSavedQueries();
  let q = queries[index];
  if (!q) return;
  if (q.l) setEditorLanguage(q.l);
  editor.setValue(q.c || "");
  queryTabMarkClean();
  globalActivateTab("tab-query");
  editor.focus();
}

function executeSavedQuery(index) {
  let queries = getSavedQueries();
  let q = queries[index];
  if (q) executeCommand(q.l, q.c);
}

function deleteSavedQuery(index) {
  let queries = getSavedQueries();
  let name = queries[index] ? queries[index].name : "";
  queries.splice(index, 1);
  storeSavedQueries(queries);
  populateSavedQueriesPanel();
  // RE-RENDERING DROPS THE FOCUSED DELETE BUTTON: HAND THE FOCUS TO THE ENTRY THAT TOOK ITS PLACE, OR THE ONE BEFORE IT,
  // SO A KEYBOARD USER IS NOT THROWN BACK TO THE TOP OF THE PAGE (ISSUE #8740)
  if (queries.length > 0)
    $("#sidebarPanelSaved .saved-query-load").eq(Math.min(index, queries.length - 1)).trigger("focus");
}

// --- History Panel ---

function populateHistoryPanel() {
  let container = $("#sidebarPanelHistory");
  let queryHistory = getQueryHistory();
  // THE STORED ENTRIES CARRY THE RAW NAME, SO THE FILTER BELOW HAS TO COMPARE AGAINST THE RAW NAME TOO (ISSUE #6830)
  let database = getCurrentDatabase();

  // Filter for current database
  let filtered = [];
  for (let i = 0; i < queryHistory.length; i++) {
    let q = queryHistory[i];
    if (q != null && q.d == database && q.l != null && q.c != null)
      filtered.push({ index: i, q: q });
  }

  // Quick-select with latest 10 queries
  let html = "<div class='history-quick-select'>";
  html += "<select class='form-select form-select-sm history-quick-dropdown'" + studioAction("loadQuickHistoryEntry", [STUDIO_ARG_THIS], "change") + " title='Load a recent query into the editor'>";
  html += "<option value='' selected disabled>Recent queries...</option>";
  let quickCount = Math.min(filtered.length, 10);
  for (let i = 0; i < quickCount; i++) {
    let q = filtered[i].q;
    let idx = filtered[i].index;
    let lang = (q.l || "sql").toUpperCase();
    let cmd = q.c || "";
    html += "<option value='" + idx + "'>[" + escapeHtml(lang) + "] " + escapeHtml(cmd) + "</option>";
  }
  html += "</select></div>";

  html += "<div class='history-toolbar'>";
  html += "<div class='form-check'><input class='form-check-input history-checkbox' type='checkbox' id='historySelectAll'" + studioAction("toggleSelectAllHistory", null, "change") + ">";
  html += "<label class='form-check-label' for='historySelectAll' style='font-size:0.72rem;'>All</label></div>";
  html += "<button class='sidebar-action-btn'" + studioAction("deleteSelectedHistory") + " title='Delete selected'><i class='fa fa-trash'></i></button>";
  html += "</div>";
  html += "<input type='text' class='history-search' id='historySearchInput' placeholder='Search history...'" + studioAction("filterHistoryEntries", null, "input") + ">";

  if (filtered.length == 0) {
    html += "<div class='sidebar-empty'><i class='fa fa-clock' style='font-size:1.5rem;color:#ccc !important;margin-bottom:8px;display:block'></i>No history yet.<br><small>Run a query to see it here.</small></div>";
    container.html(html);
    return;
  }

  // Group by date
  let groups = {};
  let noDateEntries = [];
  for (let i = 0; i < filtered.length; i++) {
    let entry = filtered[i];
    if (entry.q.t) {
      let d = new Date(entry.q.t);
      let dateKey = d.toDateString();
      if (!groups[dateKey]) groups[dateKey] = [];
      groups[dateKey].push(entry);
    } else
      noDateEntries.push(entry);
  }

  let today = new Date().toDateString();
  let yesterday = new Date(Date.now() - 86400000).toDateString();

  // Render grouped entries
  let dateKeys = Object.keys(groups);
  for (let di = 0; di < dateKeys.length; di++) {
    let dateKey = dateKeys[di];
    let label = dateKey;
    if (dateKey == today) label = "Today";
    else if (dateKey == yesterday) label = "Yesterday";
    html += "<div class='history-date-group'>" + escapeHtml(label) + "</div>";
    html += renderHistoryEntries(groups[dateKey]);
  }

  if (noDateEntries.length > 0) {
    if (dateKeys.length > 0)
      html += "<div class='history-date-group'>Older</div>";
    html += renderHistoryEntries(noDateEntries);
  }

  container.html(html);
}

function renderHistoryEntries(entries) {
  let html = "";
  for (let i = 0; i < entries.length; i++) {
    let entry = entries[i];
    let q = entry.q;
    let idx = entry.index;
    let lang = escapeHtml(q.l || "sql");
    let cmd = escapeHtml(q.c || "");
    // EVERY CHECKBOX GETS ITS OWN NAME, OR A SCREEN READER HEARS THE SAME "SELECT HISTORY ENTRY" ON EVERY ROW (ISSUE #8740)
    let rawCmd = q.c || "";
    let checkLabel = escapeHtml("Select history entry: " + (rawCmd.length > 60 ? rawCmd.substring(0, 60) + "..." : rawCmd));
    let time = "";
    if (q.t) {
      let d = new Date(q.t);
      time = ("0" + d.getHours()).slice(-2) + ":" + ("0" + d.getMinutes()).slice(-2);
    }

    html += "<div class='history-entry' data-index='" + idx + "' data-cmd='" + cmd.toLowerCase() + "'>";
    html += "<input type='checkbox' class='history-checkbox history-item-check' data-index='" + idx + "' data-stop-propagation aria-label='" + checkLabel + "'>";
    // A REAL BUTTON, SO THE ENTRY IS REACHABLE WITH TAB AND LOADED WITH ENTER/SPACE (ISSUE #8740). A BUTTON ONLY ADMITS
    // PHRASING CONTENT, HENCE THE SPANS: THEIR LAYOUT COMES FROM THE CSS CLASSES, NOT FROM THE ELEMENT
    html += "<button type='button' class='history-entry-content' title='Click to load into the editor'" + studioAction("loadHistoryEntry", [idx]) + ">";
    html += "<span class='history-meta'>";
    if (time) html += "<span class='history-time'>" + time + "</span>";
    html += "<span class='history-lang'>" + lang + "</span>";
    html += "</span>";
    html += "<span class='history-cmd'>" + cmd + "</span>";
    html += "</button></div>";
  }
  return html;
}

function loadHistoryEntry(index) {
  let queryHistory = getQueryHistory();
  let q = queryHistory[index];
  if (!q) return;
  if (q.l) setEditorLanguage(q.l);
  editor.setValue(q.c || "");
  queryTabMarkClean();
  globalActivateTab("tab-query");
  editor.focus();
}

function loadQuickHistoryEntry(selectEl) {
  let index = parseInt(selectEl.value);
  if (!isNaN(index)) {
    loadHistoryEntry(index);
    selectEl.selectedIndex = 0;
  }
}

function filterHistoryEntries() {
  let search = ($("#historySearchInput").val() || "").toLowerCase();
  $("#sidebarPanelHistory .history-entry").each(function () {
    let cmd = $(this).attr("data-cmd") || "";
    if (search == "" || cmd.indexOf(search) >= 0)
      $(this).show();
    else
      $(this).hide();
  });
}

function toggleSelectAllHistory() {
  let checked = $("#historySelectAll").prop("checked");
  $(".history-item-check:visible").prop("checked", checked);
}

function deleteSelectedHistory() {
  let indices = [];
  $(".history-item-check:checked").each(function () {
    indices.push(parseInt($(this).attr("data-index")));
  });
  if (indices.length == 0) {
    globalNotify("History", "No entries selected.", "warning");
    return;
  }

  // Sort descending so splicing doesn't shift indices
  indices.sort(function (a, b) { return b - a; });

  let queryHistory = getQueryHistory();
  for (let i = 0; i < indices.length; i++)
    queryHistory.splice(indices[i], 1);

  globalStorageSave("database.query.history", JSON.stringify(queryHistory));
  populateHistoryPanel();
}

// --- Function Reference ---

function loadFunctionReference() {
  $.ajax({
    url: "js/function-reference.json",
    type: "GET",
    dataType: "json",
    success: function(data) {
      globalFunctionReference = data;
      initArcadeDBModes();
    },
    error: function() {
      globalFunctionReference = null;
    }
  });
}

function initArcadeDBModes() {
  var sqlKw = (globalFunctionReference && globalFunctionReference.sqlKeywords) || [];
  var sqlKwObj = {};
  for (var i = 0; i < sqlKw.length; i++)
    sqlKwObj[sqlKw[i]] = true;

  CodeMirror.defineMIME("arcadedb-sql", {
    name: "sql",
    keywords: sqlKwObj,
    builtin: {},
    atoms: { "false": true, "true": true, "null": true },
    operatorChars: /^[*+\-%<>!=&|~^\/\?]/
  });

  // Refresh the editor mode so it picks up the new keywords
  if (typeof editor !== "undefined" && editor) {
    var language = $("#inputLanguage").val();
    if (language === "sql" || language === "sqlScript")
      editor.setOption("mode", "arcadedb-sql");
  }
}

function buildSchemaTablesForHint() {
  var tables = {};
  if (!globalSchemaTypes)
    return tables;
  for (var i = 0; i < globalSchemaTypes.length; i++) {
    var row = globalSchemaTypes[i];
    var typeName = row.name;
    if (!typeName)
      continue;
    var props = [];
    if (row.properties) {
      for (var k in row.properties) {
        var property = row.properties[k];
        if (property && property.name)
          props.push(property.name);
      }
    }
    tables[typeName] = props;
  }
  return tables;
}

function resolveGrammarContext(cm, grammarTree) {
  if (!grammarTree)
    return null;

  var cur = cm.getCursor();
  var fullText = cm.getRange({ line: 0, ch: 0 }, cur);
  var lastSemicolon = fullText.lastIndexOf(";");
  var stmtText = (lastSemicolon >= 0) ? fullText.substring(lastSemicolon + 1) : fullText;

  var tokens = stmtText.trim().toUpperCase().match(/[A-Z_]+/g) || [];
  if (tokens.length === 0)
    return grammarTree["_start"];

  var state = "_start";
  var node = grammarTree[state];
  for (var i = 0; i < tokens.length; i++) {
    var token = tokens[i];
    // Try compound keywords: check if this + next form a compound like "GROUP BY", "ORDER BY", etc.
    if (i + 1 < tokens.length) {
      var compound = token + " " + tokens[i + 1];
      var compoundKey = token + "_" + tokens[i + 1];
      // Check if compound matches a keyword in current node
      if (node && node.keywords) {
        var isCompound = false;
        for (var k = 0; k < node.keywords.length; k++) {
          if (node.keywords[k] === compound) {
            isCompound = true;
            break;
          }
        }
        if (isCompound) {
          // Try state transition with compound key
          var compoundCandidates = [
            state + "." + compoundKey + "._target",
            state + "." + compoundKey + "._name",
            state + "." + compoundKey,
            compoundKey
          ];
          for (var c = 0; c < compoundCandidates.length; c++) {
            if (grammarTree[compoundCandidates[c]]) {
              state = compoundCandidates[c];
              node = grammarTree[state];
              i++; // skip next token
              break;
            }
          }
          continue;
        }
      }
    }
    // Try progressively specific paths
    var candidates = [
      state + "." + token + "._target",
      state + "." + token + "._name",
      state + "." + token + "._after",
      state + "." + token + "._projection",
      state + "." + token + "._pattern",
      state + "." + token,
      token
    ];
    for (var c = 0; c < candidates.length; c++) {
      if (grammarTree[candidates[c]]) {
        state = candidates[c];
        node = grammarTree[state];
        break;
      }
    }
  }
  return node;
}

function arcadedbHint(cm) {
  var language = $("#inputLanguage").val();
  var isSql = (language === "sql" || language === "sqlScript");
  var isCypher = (language === "cypher" || language === "opencypher");

  if (isSql)
    return arcadedbSqlHint(cm);
  else if (isCypher)
    return arcadedbCypherHint(cm);
  else
    return arcadedbFunctionHint(cm);
}

function arcadedbSqlHint(cm) {
  var ref = globalFunctionReference;
  var grammarTree = ref && ref.sqlGrammar;
  var ctx = resolveGrammarContext(cm, grammarTree);

  var cur = cm.getCursor();
  var line = cm.getLine(cur.line);
  var end = cur.ch;
  var start = end;
  while (start > 0 && /[\w._]/.test(line.charAt(start - 1)))
    start--;
  var word = line.substring(start, end);
  var upperWord = word.toUpperCase();

  // Check if we're in a TypeName.property context (dot completion)
  var tables = buildSchemaTablesForHint();
  var sqlResult = null;
  if (CodeMirror.hint && CodeMirror.hint.sql && Object.keys(tables).length > 0) {
    try {
      sqlResult = CodeMirror.hint.sql(cm, { tables: tables, completeSingle: false, disableKeywords: true });
    } catch (e) {
      // sql-hint may fail if mode config is not available
    }
  }

  var completions = [];
  var seen = {};

  // Add grammar-contextual keywords
  if (ctx && ctx.keywords) {
    for (var i = 0; i < ctx.keywords.length; i++) {
      var kw = ctx.keywords[i];
      if (upperWord.length === 0 || kw.toUpperCase().indexOf(upperWord) === 0) {
        if (!seen[kw.toUpperCase()]) {
          seen[kw.toUpperCase()] = true;
          completions.push({ text: kw, displayText: kw, className: "arcadedb-hint-keyword" });
        }
      }
    }
  }

  // Add dynamic completions based on context expectations
  if (ctx && ctx.expect) {
    var expectTypes = false, expectFunctions = false, expectProperties = false;
    for (var i = 0; i < ctx.expect.length; i++) {
      if (ctx.expect[i] === "type" || ctx.expect[i] === "expression")
        expectTypes = true;
      if (ctx.expect[i] === "function" || ctx.expect[i] === "expression")
        expectFunctions = true;
      if (ctx.expect[i] === "property" || ctx.expect[i] === "expression")
        expectProperties = true;
    }

    if (expectTypes && globalSchemaTypes) {
      for (var i = 0; i < globalSchemaTypes.length; i++) {
        var typeName = globalSchemaTypes[i].name;
        if (typeName && (upperWord.length === 0 || typeName.toUpperCase().indexOf(upperWord) === 0)) {
          if (!seen[typeName.toUpperCase()]) {
            seen[typeName.toUpperCase()] = true;
            completions.push({ text: typeName, displayText: typeName, className: "arcadedb-hint-type" });
          }
        }
      }
    }

    if (expectFunctions && ref && ref.autocomplete) {
      var funcs = ref.autocomplete;
      for (var i = 0; i < funcs.length; i++) {
        if (upperWord.length === 0 || funcs[i].toUpperCase().indexOf(upperWord) === 0) {
          if (!seen[funcs[i].toUpperCase()]) {
            seen[funcs[i].toUpperCase()] = true;
            var info = findFunctionInfo(funcs[i]);
            completions.push({
              text: funcs[i],
              displayText: info ? funcs[i] + " - " + info.syntax : funcs[i],
              className: "arcadedb-hint-function"
            });
          }
        }
      }
    }

    if (expectProperties) {
      for (var tName in tables) {
        var props = tables[tName];
        for (var j = 0; j < props.length; j++) {
          if (upperWord.length === 0 || props[j].toUpperCase().indexOf(upperWord) === 0) {
            if (!seen[props[j].toUpperCase()]) {
              seen[props[j].toUpperCase()] = true;
              completions.push({ text: props[j], displayText: props[j], className: "arcadedb-hint-property" });
            }
          }
        }
      }
    }
  }

  // Add sql-hint results (handles TypeName.property via sql-hint.js)
  if (sqlResult && sqlResult.list) {
    for (var j = 0; j < sqlResult.list.length; j++) {
      var item = sqlResult.list[j];
      var text = (typeof item === "string") ? item : item.text;
      if (!seen[text.toUpperCase()]) {
        seen[text.toUpperCase()] = true;
        completions.push(typeof item === "string" ? { text: item, displayText: item } : item);
      }
    }
  }

  if (completions.length === 0)
    return;

  return { list: completions, from: CodeMirror.Pos(cur.line, start), to: CodeMirror.Pos(cur.line, end) };
}

function arcadedbCypherHint(cm) {
  var ref = globalFunctionReference;
  var grammarTree = ref && ref.cypherGrammar;
  var ctx = resolveGrammarContext(cm, grammarTree);

  var cur = cm.getCursor();
  var line = cm.getLine(cur.line);
  var end = cur.ch;
  var start = end;
  while (start > 0 && /[\w._]/.test(line.charAt(start - 1)))
    start--;
  var word = line.substring(start, end);
  var upperWord = word.toUpperCase();

  var completions = [];
  var seen = {};

  // Add grammar-contextual keywords
  if (ctx && ctx.keywords) {
    for (var i = 0; i < ctx.keywords.length; i++) {
      var kw = ctx.keywords[i];
      if (upperWord.length === 0 || kw.toUpperCase().indexOf(upperWord) === 0) {
        if (!seen[kw.toUpperCase()]) {
          seen[kw.toUpperCase()] = true;
          completions.push({ text: kw, displayText: kw, className: "arcadedb-hint-keyword" });
        }
      }
    }
  }

  // Add dynamic completions based on context expectations
  if (ctx && ctx.expect) {
    for (var i = 0; i < ctx.expect.length; i++) {
      if ((ctx.expect[i] === "expression" || ctx.expect[i] === "property") && globalSchemaTypes) {
        for (var j = 0; j < globalSchemaTypes.length; j++) {
          var typeName = globalSchemaTypes[j].name;
          if (typeName && (upperWord.length === 0 || typeName.toUpperCase().indexOf(upperWord) === 0)) {
            if (!seen[typeName.toUpperCase()]) {
              seen[typeName.toUpperCase()] = true;
              completions.push({ text: typeName, displayText: typeName, className: "arcadedb-hint-type" });
            }
          }
        }
      }
    }
  }

  // Add function names
  if (ref && ref.autocomplete) {
    var funcs = ref.autocomplete;
    for (var i = 0; i < funcs.length; i++) {
      if (word.length >= 2 && funcs[i].toUpperCase().indexOf(upperWord) === 0) {
        if (!seen[funcs[i].toUpperCase()]) {
          seen[funcs[i].toUpperCase()] = true;
          var info = findFunctionInfo(funcs[i]);
          completions.push({
            text: funcs[i],
            displayText: info ? funcs[i] + " - " + info.syntax : funcs[i],
            className: "arcadedb-hint-function"
          });
        }
      }
    }
  }

  if (completions.length === 0)
    return;

  return { list: completions, from: CodeMirror.Pos(cur.line, start), to: CodeMirror.Pos(cur.line, end) };
}

function arcadedbFunctionHint(cm) {
  if (!globalFunctionReference || !globalFunctionReference.autocomplete)
    return;

  var cur = cm.getCursor();
  var line = cm.getLine(cur.line);
  var end = cur.ch;
  var start = end;
  while (start > 0 && /[\w._]/.test(line.charAt(start - 1)))
    start--;
  var word = line.substring(start, end);
  if (word.length < 2)
    return;

  var lowerWord = word.toLowerCase();
  var matches = [];
  var list = globalFunctionReference.autocomplete;

  for (var i = 0; i < list.length; i++) {
    if (list[i].toLowerCase().indexOf(lowerWord) === 0)
      matches.push(list[i]);
  }

  if (matches.length === 0)
    return;

  var completions = [];
  for (var i = 0; i < matches.length; i++) {
    var info = findFunctionInfo(matches[i]);
    completions.push({
      text: matches[i],
      displayText: info ? matches[i] + " - " + info.syntax : matches[i],
      className: "arcadedb-hint-item"
    });
  }

  return {
    list: completions,
    from: CodeMirror.Pos(cur.line, start),
    to: CodeMirror.Pos(cur.line, end)
  };
}

function findFunctionInfo(name) {
  if (!globalFunctionReference || !globalFunctionReference.categories)
    return null;

  var cats = globalFunctionReference.categories;
  for (var section in cats) {
    var subcats = cats[section];
    for (var cat in subcats) {
      var funcs = subcats[cat];
      for (var i = 0; i < funcs.length; i++) {
        if (funcs[i].name === name)
          return funcs[i];
      }
    }
  }
  return null;
}

// --- Reference Panel ---

function populateReferencePanel() {
  let container = $("#sidebarPanelReference");
  let sections = [
    {
      title: "SQL", lang: "sql",
      examples: [
        { label: "SELECT", code: "SELECT * FROM MyType" },
        { label: "SELECT with WHERE", code: "SELECT * FROM MyType WHERE name = 'value'" },
        { label: "INSERT", code: "INSERT INTO MyType SET name = 'value', age = 25" },
        { label: "UPDATE", code: "UPDATE MyType SET name = 'new' WHERE name = 'old'" },
        { label: "DELETE", code: "DELETE FROM MyType WHERE name = 'value'" },
        { label: "CREATE TYPE (Vertex)", code: "CREATE VERTEX TYPE MyVertex" },
        { label: "CREATE TYPE (Edge)", code: "CREATE EDGE TYPE MyEdge" },
        { label: "CREATE TYPE (Document)", code: "CREATE DOCUMENT TYPE MyDoc" },
        { label: "CREATE PROPERTY", code: "CREATE PROPERTY MyType.name STRING" },
        { label: "CREATE INDEX", code: "CREATE INDEX ON MyType (name) UNIQUE" },
        { label: "CREATE EDGE", code: "CREATE EDGE MyEdge FROM #1:0 TO #2:0 SET weight = 1.0" },
        { label: "MATCH", code: "MATCH {type: Person, as: p} -FriendOf-> {as: f} RETURN p, f" },
        { label: "CREATE MATERIALIZED VIEW", code: "CREATE MATERIALIZED VIEW MyView REFRESH MANUAL AS SELECT name, count(*) AS cnt FROM MyType GROUP BY name" },
        { label: "REFRESH MATERIALIZED VIEW", code: "REFRESH MATERIALIZED VIEW MyView" },
        { label: "ALTER MATERIALIZED VIEW", code: "ALTER MATERIALIZED VIEW MyView REFRESH PERIODIC EVERY 5 MINUTE" },
        { label: "DROP MATERIALIZED VIEW", code: "DROP MATERIALIZED VIEW MyView" }
      ]
    },
    {
      title: "Cypher", lang: "opencypher",
      examples: [
        { label: "MATCH all", code: "MATCH (n) RETURN n" },
        { label: "MATCH with label", code: "MATCH (n:Person) RETURN n" },
        { label: "MATCH relationship", code: "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b" },
        { label: "CREATE node", code: "CREATE (n:Person {name: 'John', age: 30}) RETURN n" },
        { label: "WHERE clause", code: "MATCH (n:Person) WHERE n.age > 25 RETURN n.name" }
      ]
    },
    {
      title: "Gremlin", lang: "gremlin",
      examples: [
        { label: "All vertices", code: "g.V()" },
        { label: "All edges", code: "g.E()" },
        { label: "Filter by property", code: "g.V().has('name', 'John')" },
        { label: "Outgoing edges", code: "g.V().has('name', 'John').out('knows')" },
        { label: "Incoming edges", code: "g.V().has('name', 'John').in('knows')" },
        { label: "Path traversal", code: "g.V().has('name', 'John').out().out().path()" }
      ]
    },
    {
      title: "GraphQL", lang: "graphql",
      examples: [
        { label: "Query type", code: "{ bookByName(name: \"Harry\") { name, author } }" }
      ]
    }
  ];

  let html = "";
  for (let s = 0; s < sections.length; s++) {
    let sec = sections[s];
    html += "<div class='reference-section'>";
    // HEADERS, EXAMPLES AND FUNCTION ENTRIES ARE REAL BUTTONS SO THEY ARE REACHABLE WITH TAB AND TRIGGERED WITH ENTER/SPACE.
    // A BUTTON ONLY ADMITS PHRASING CONTENT; A HEADER REPORTS ITS OPEN STATE THROUGH aria-expanded (ISSUE #9375)
    html += "<button type='button' class='reference-section-header' aria-expanded='false'" + studioAction("toggleReferenceSection", [STUDIO_ARG_THIS]) + "><span>" + sec.title + "</span><i class='fa fa-chevron-right' aria-hidden='true'></i></button>";
    html += "<div class='reference-section-body'>";
    for (let e = 0; e < sec.examples.length; e++) {
      let ex = sec.examples[e];
      html += "<button type='button' class='reference-example' title='" + escapeHtml(ex.label) + "'" + studioAction("pasteReferenceExample", [ex.code, sec.lang]) + ">";
      html += "<small style='color:#999;font-family:inherit;'>" + escapeHtml(ex.label) + "</small><br>";
      html += escapeHtml(ex.code);
      html += "</button>";
    }
    html += "</div></div>";
  }

  // --- Function Reference ---
  if (globalFunctionReference && globalFunctionReference.categories) {
    html += "<div style='margin-top:12px;border-top:1px solid var(--border-main);padding-top:8px;'>";
    html += "<div style='font-weight:600;font-size:0.85rem;margin-bottom:6px;'>Function Reference</div>";
    html += "<input type='text' id='functionRefFilter' class='form-control form-control-sm' placeholder='Filter functions...'" + studioAction("filterFunctionReference", [STUDIO_ARG_VALUE], "input") + " style='margin-bottom:8px;' />";

    var cats = globalFunctionReference.categories;
    for (var section in cats) {
      html += "<div class='reference-section fn-ref-section'>";
      html += "<button type='button' class='reference-section-header' aria-expanded='false'" + studioAction("toggleReferenceSection", [STUDIO_ARG_THIS]) + "><span>" + escapeHtml(section) + "</span><i class='fa fa-chevron-right' aria-hidden='true'></i></button>";
      html += "<div class='reference-section-body'>";
      var subcats = cats[section];
      for (var cat in subcats) {
        html += "<div class='fn-ref-category' data-category='" + escapeHtml(cat) + "'>";
        html += "<div style='font-size:0.75rem;font-weight:600;color:var(--color-brand-text);margin:4px 0 2px;'>" + escapeHtml(cat) + "</div>";
        var funcs = subcats[cat];
        for (var i = 0; i < funcs.length; i++) {
          var fn = funcs[i];
          var syntax = escapeHtml(fn.syntax);
          var desc = fn.description ? escapeHtml(fn.description) : "";
          var title = desc ? desc : syntax;
          html += "<button type='button' class='reference-example fn-ref-item' data-name='" + escapeHtml(fn.name) + "' title='" + title + "'" + studioAction("insertFunctionSyntax", [fn.syntax]) + ">";
          html += "<code style='font-size:0.72rem;'>" + syntax + "</code>";
          if (desc)
            html += "<br><small style='color:#888;font-size:0.65rem;'>" + desc + "</small>";
          html += "</button>";
        }
        html += "</div>";
      }
      html += "</div></div>";
    }
    html += "</div>";
  }

  container.html(html);
}

function filterFunctionReference(query) {
  var lowerQuery = query.toLowerCase();
  $(".fn-ref-item").each(function() {
    var name = $(this).attr("data-name") || "";
    var text = $(this).text().toLowerCase();
    if (lowerQuery === "" || name.indexOf(lowerQuery) >= 0 || text.indexOf(lowerQuery) >= 0)
      $(this).show();
    else
      $(this).hide();
  });
  $(".fn-ref-category").each(function() {
    var visibleItems = $(this).find(".fn-ref-item:visible").length;
    if (visibleItems > 0)
      $(this).show();
    else
      $(this).hide();
  });
  // Auto-expand sections with matching results when filtering
  if (lowerQuery.length > 0) {
    $(".fn-ref-section .reference-section-body").addClass("open");
    $(".fn-ref-section .reference-section-header i").addClass("open");
    $(".fn-ref-section .reference-section-header").attr("aria-expanded", "true");
  }
}

function insertFunctionSyntax(syntax) {
  var tmp = document.createElement("textarea");
  tmp.innerHTML = syntax;
  var decoded = tmp.value;
  var cur = editor.getCursor();
  editor.replaceRange(decoded, cur);
  editor.focus();
}

function toggleReferenceSection(header) {
  let body = $(header).next(".reference-section-body");
  let icon = $(header).find("i.fa-chevron-right");
  body.toggleClass("open");
  icon.toggleClass("open");
  $(header).attr("aria-expanded", body.hasClass("open") ? "true" : "false");
}

function pasteReferenceExample(code, lang) {
  // Decode HTML entities back to plain text
  let tmp = document.createElement("textarea");
  tmp.innerHTML = code;
  let decoded = tmp.value;
  if (lang) setEditorLanguage(lang);
  editor.setValue(decoded);
  editor.focus();
}

// --- Settings Panel ---

function populateSettingsPanel() {
  let container = $("#sidebarPanelSettings");

  let truncateSaved = globalStorageLoad("table.truncateColumns");
  let truncateChecked = (truncateSaved == null || truncateSaved == "true") ? "checked" : "";

  let fitSaved = globalStorageLoad("table.fitInPage");
  let fitChecked = (fitSaved == "true") ? "checked" : "";

  let currentLimit = $("#inputLimit").val() || "20";

  let html = "<div class='settings-section'>";
  html += "<div class='settings-section-header'>Table Settings</div>";
  html += "<div class='settings-row'><label>Truncate long values</label>";
  html += "<input type='checkbox' class='form-check-input' id='settingTruncate' " + truncateChecked + studioAction("applySidebarSetting", ["table.truncateColumns", STUDIO_ARG_CHECKED], "change") + "></div>";
  html += "<div class='settings-row'><label>Fit table in page</label>";
  html += "<input type='checkbox' class='form-check-input' id='settingFitPage' " + fitChecked + studioAction("applySidebarSetting", ["table.fitInPage", STUDIO_ARG_CHECKED], "change") + "></div>";
  html += "</div>";

  html += "<div class='settings-section'>";
  html += "<div class='settings-section-header'>Query Defaults</div>";
  html += "<div class='settings-row'><label>Default auto-limit</label>";
  html += "<select id='settingDefaultLimit'" + studioAction("applyDefaultLimit", [STUDIO_ARG_VALUE], "change") + ">";
  let limits = [{ v: "20", l: "20" }, { v: "100", l: "100" }, { v: "500", l: "500" }, { v: "-1", l: "No limit" }];
  for (let i = 0; i < limits.length; i++) {
    let sel = limits[i].v == currentLimit ? " selected" : "";
    html += "<option value='" + limits[i].v + "'" + sel + ">" + limits[i].l + "</option>";
  }
  html += "</select></div>";
  html += "</div>";

  let spacingVal = globalGraphSettings ? (globalGraphSettings.graphSpacing || 20) : 20;
  let cumulativeChecked = (globalGraphSettings && globalGraphSettings.cumulativeSelection) ? "checked" : "";
  let nodeSizeVal = globalGraphSettings ? (globalGraphSettings.nodeSize || 25) : 25;
  let defaultLabelVal = graphDefaultLabelSetting(globalGraphSettings ? globalGraphSettings.defaultLabel : null);
  let maxLabelVal = globalGraphSettings ? (globalGraphSettings.maxLabelLength || 45) : 45;
  let physicsChecked = physicsEnabled() ? "checked" : "";
  let physicsRepulsionVal = physicsRepulsionSetting();
  let physicsGravityVal = physicsGravitySetting();
  let physicsEdgeLengthVal = physicsEdgeLengthSetting();
  let physicsPaddingVal = physicsPaddingSetting();

  html += "<div class='settings-section'>";
  html += "<div class='settings-section-header'>Graph Settings</div>";
  html += "<div class='settings-row'><label>Node Size: <span id='settingNodeSizeVal'>" + nodeSizeVal + "</span></label>";
  html += "<input type='range' class='form-range' id='settingNodeSize' min='15' max='80' step='5' value='" + nodeSizeVal + "'" + studioAction("applyNodeSize", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Default Label</label>";
  html += "<select class='form-select form-select-sm' id='settingDefaultLabel'" + studioAction("applyDefaultLabel", [STUDIO_ARG_VALUE], "change") + ">";
  html += "<option value='" + GRAPH_LABEL_AUTO + "'" + (defaultLabelVal == GRAPH_LABEL_AUTO ? " selected" : "") + ">Automatic (name, title or label)</option>";
  html += "<option value='" + GRAPH_LABEL_NONE + "'" + (defaultLabelVal == GRAPH_LABEL_NONE ? " selected" : "") + ">(none)</option>";
  html += "<option value='name'" + (defaultLabelVal == "name" ? " selected" : "") + ">name</option>";
  html += "<option value='@type'" + (defaultLabelVal == "@type" ? " selected" : "") + ">@type</option>";
  html += "</select></div>";
  html += "<div class='settings-row'><label>Max Label Length: <span id='settingMaxLabelVal'>" + (maxLabelVal == 0 ? "off" : maxLabelVal) + "</span></label>";
  html += "<input type='range' class='form-range' id='settingMaxLabel' min='0' max='100' step='5' value='" + maxLabelVal + "'" + studioAction("applyMaxLabelLength", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Graph Spacing: <span id='settingGraphSpacingVal'>" + spacingVal + "</span></label>";
  html += "<input type='range' class='form-range' id='settingGraphSpacing' min='10' max='150' step='10' value='" + spacingVal + "'" + studioAction("applyGraphSpacing", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Live Physics</label>";
  html += "<input type='checkbox' class='form-check-input' id='settingPhysics' " + physicsChecked + studioAction("physicsSetEnabled", [STUDIO_ARG_CHECKED], "change") + "></div>";
  html += "<div class='settings-row'><label>Repulsion: <span id='settingPhysicsRepulsionVal'>" + physicsRepulsionVal + "</span></label>";
  html += "<input type='range' class='form-range' id='settingPhysicsRepulsion' min='0' max='" + PHYSICS_MAX_LEVEL + "' step='1' value='" + physicsRepulsionVal + "'" + studioAction("applyPhysicsRepulsion", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Gravity: <span id='settingPhysicsGravityVal'>" + physicsGravityVal + "</span></label>";
  html += "<input type='range' class='form-range' id='settingPhysicsGravity' min='0' max='" + PHYSICS_MAX_LEVEL + "' step='1' value='" + physicsGravityVal + "'" + studioAction("applyPhysicsGravity", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Edge Length: <span id='settingPhysicsEdgeLengthVal'>" + physicsEdgeLengthVal + "</span></label>";
  html += "<input type='range' class='form-range' id='settingPhysicsEdgeLength' min='1' max='" + PHYSICS_MAX_LEVEL + "' step='1' value='" + physicsEdgeLengthVal + "'" + studioAction("applyPhysicsEdgeLength", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Node Padding: <span id='settingPhysicsPaddingVal'>" + physicsPaddingVal + "</span></label>";
  html += "<input type='range' class='form-range' id='settingPhysicsPadding' min='0' max='" + PHYSICS_MAX_LEVEL + "' step='1' value='" + physicsPaddingVal + "'" + studioAction("applyPhysicsPadding", [STUDIO_ARG_VALUE], "change") + "></div>";
  html += "<div class='settings-row'><label>Cumulative Selection</label>";
  html += "<input type='checkbox' class='form-check-input' id='settingCumulativeSelection' " + cumulativeChecked + studioAction("applyCumulativeSelection", [STUDIO_ARG_CHECKED], "change") + "></div>";
  html += "</div>";

  html += "<div class='settings-section'>";
  html += "<div class='settings-section-header'>Keyboard Shortcuts</div>";
  html += "<div style='font-size:0.75rem;color:#666;padding:0 2px;'>";
  html += "<div style='margin-bottom:4px;'><kbd>Ctrl+Enter</kbd> Execute query</div>";
  html += "<div style='margin-bottom:4px;'><kbd>Ctrl+Up</kbd> Previous history</div>";
  html += "<div style='margin-bottom:4px;'><kbd>Ctrl+Down</kbd> Next history</div>";
  html += "<div><kbd>Alt+/</kbd> Autocomplete (keywords, types, functions)</div>";
  html += "</div></div>";

  container.html(html);
}

function applySidebarSetting(key, value) {
  globalStorageSave(key, value.toString());
  // Re-render table if it's currently visible
  let activeTab = $("#tabs-command .active").attr("id");
  if (activeTab == "tab-table-sel") renderTable();
}

function applyDefaultLimit(value) {
  $("#inputLimit").val(value);
}

function applyGraphSpacing(value) {
  globalGraphSettings.graphSpacing = parseInt(value);
  $("#settingGraphSpacingVal").text(value);
  saveGraphGlobalSettings();
  if (globalCy != null) {
    globalGraphSettings._spacingChanged = true;
    renderGraph();
  }
}

function applyCumulativeSelection(checked) {
  globalGraphSettings.cumulativeSelection = checked;
  saveGraphGlobalSettings();
}

function applyPhysicsRepulsion(value) {
  applyPhysicsLevel("physicsRepulsion", value, "#settingPhysicsRepulsionVal");
}

function applyPhysicsGravity(value) {
  applyPhysicsLevel("physicsGravity", value, "#settingPhysicsGravityVal");
}

function applyPhysicsEdgeLength(value) {
  applyPhysicsLevel("physicsEdgeLength", value, "#settingPhysicsEdgeLengthVal");
}

function applyPhysicsPadding(value) {
  applyPhysicsLevel("physicsPadding", value, "#settingPhysicsPaddingVal");
}

/**
 * A live physics slider: the value is stored, shown and handed to the simulation, which starts moving again with
 * the new forces.
 */
function applyPhysicsLevel(setting, value, labelSelector) {
  globalGraphSettings[setting] = parseInt(value);
  $(labelSelector).text(value);
  saveGraphGlobalSettings();
  physicsReheat();
}

function applyNodeSize(value) {
  globalGraphSettings.nodeSize = parseInt(value);
  $("#settingNodeSizeVal").text(value);
  saveGraphGlobalSettings();
  if (globalCy != null) renderGraph();
}

function applyMaxLabelLength(value) {
  globalGraphSettings.maxLabelLength = parseInt(value);
  $("#settingMaxLabelVal").text(value == 0 ? "off" : value);
  saveGraphGlobalSettings();
  if (globalCy != null) renderGraph();
}

function applyDefaultLabel(value) {
  globalGraphSettings.defaultLabel = value;
  saveGraphGlobalSettings();
  if (globalCy != null) renderGraph();
}

/**
 * Renders the number of returned rows, flagging a response the server cut short at its row limit so a partial
 * result cannot be read as a complete one (issue #5711).
 */
function resultCountHtml(data, count) {
  if (data.truncated === true)
    return count + ' <span class="text-warning" title="More rows matched: raise the limit to see them.">(truncated)</span>';
  return String(count);
}

function renderResultCount(data, count) {
  $("#result-num").html(resultCountHtml(data, count));
}

function browseType(typeName) {
  let database = getCurrentDatabase();
  if (!database) return;

  let limit = parseInt($("#inputLimit").val()) || 100;
  let query = "select from " + quoteSqlName(typeName);

  setEditorLanguage("sql");
  editor.setValue(query);
  globalActivateTab("tab-query");

  let activeTab = $("#tabs-command .active").attr("id");
  let onGraph = (activeTab == "tab-graph-sel");

  // Honor the user's currently active result tab. Only on the graph tab
  // do we keep the append-to-existing-graph behavior.
  if (!onGraph) {
    executeCommand("sql", query);
    return;
  }

  const run = queryRunStart();
  // The canvas this browse was asked from: the answer is added to that canvas or to none
  const canvas = globalCy;

  jQuery.ajax({
    type: "POST",
    url: "api/v1/command/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: query, limit: limit, serializer: "studio" }),
    beforeSend: function(xhr) { xhr.setRequestHeader("Authorization", globalCredentials); }
  }).done(function(data) {
    const tab = queryRunOwner(queryTabs, run);
    if (tab == null) return;

    if (tab.id !== queryTabs.activeId) {
      // The tab is not showing, so there is no canvas to append to: say so instead of replacing what it kept
      queryTabNotify(tab, "Browse", "The result of " + query + " arrived after you left this tab and was not added to its graph. Run it again here.", "warning");
      return;
    }

    $("#resultJson").val(JSON.stringify(data, null, 2));

    if (canvas != null && globalCy === canvas && globalResultset != null && data.result.vertices.length > 0) {
      reportAppendResult(appendToGraph(data.result));
      $("#result-num").html(globalResultset.vertices.length + " vertices, " + globalTotalEdges + " edges");
    } else {
      queryResultStore(tab, {
        result: data.result,
        countHtml: resultCountHtml(data, data.result.records.length),
        elapsed: $("#result-elapsed").html(),
        json: JSON.stringify(data, null, 2),
        explainText: $("#resultExplain").val(),
        explainPlan: globalExplainPlan,
        profileData: tab.profileData,
      });
      renderGraph();
    }

    $("#inputGraphSearch").val("");
    graphFinderReset();
  }).fail(function(jqXHR) {
    const tab = queryRunOwner(queryTabs, run);
    if (tab == null) return;
    queryTabNotifyError(tab, jqXHR.responseText);
  }).always(function() {
    queryRunFinish(run);
  });
}

/**
 * The "Add to graph" button: runs the editor query (the selection, or the whole editor, as Run does) and merges its
 * graph result into the graph on the canvas instead of replacing it. It never replaces: when the graph cannot take the
 * result (no graph, another database, a language that does not return a graph, a failed or empty query) the graph is
 * left exactly as it was and the user is told why.
 */
function appendQueryToGraph() {
  const database = getCurrentDatabase();
  const language = $("#inputLanguage").val();

  const blocked = graphAppendBlockedReason(database, language, $("#tabs-command .active").attr("id"));
  if (blocked != null) {
    globalNotify("Add to graph", blocked, "info");
    return;
  }

  let command = editor.getSelection();
  if (command == null || command.length <= 4) command = editor.getValue();
  if (command == null || command.trim() === "") {
    globalNotify("Add to graph", "The query is empty.", "info");
    return;
  }

  const graph = globalCy;

  globalGraphAppendBusy = true;
  updateGraphAppendButton();
  $("#executeSpinner").show();

  const beginTime = new Date();

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({ language: language, command: command, limit: parseInt($("#inputLimit").val()), serializer: "studio" }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      // The graph on the canvas, or the database, changed while the query ran: the result belongs to another graph
      if (globalCy !== graph || getCurrentDatabase() !== database || globalGraphDatabase !== database) {
        globalNotify("Add to graph", "The graph or the database changed while the query ran, so its result was not added.", "warning");
        return;
      }

      const summary = appendToGraph(data.result);
      if (summary == null) globalNotify("Add to graph", "The server returned no result to add, the graph is unchanged.", "info");
      reportAppendResult(summary);
      if (summary != null && summary.outcome !== "noGraphElements") {
        $("#result-elapsed").html(new Date() - beginTime);
        $("#result-num").html(globalResultset.vertices.length + " vertices, " + globalTotalEdges + " edges");
      }
      $("#inputGraphSearch").val("");
    })
    .fail(function (jqXHR) {
      globalNotifyError(jqXHR.responseText);
    })
    .always(function () {
      globalGraphAppendBusy = false;
      $("#executeSpinner").hide();
      updateGraphAppendButton();
    });
}

// Quick-action helpers for the type and view detail panes. The SQL is built here, where quoteSqlName() applies, instead of
// being spelled out inside an inline onclick attribute: a name embedded there would have to survive HTML decoding, JS string
// parsing and SQL quoting at once, and only the first of those was handled.
function browseRecords(typeName) {
  executeCommand("sql", "select from " + quoteSqlName(typeName));
}

function browseRecordsWithConnections(typeName) {
  executeCommand("sql", "select *, bothE() as `@edges` from " + quoteSqlName(typeName));
}

function countRecords(typeName) {
  executeCommand("sql", "select count(*) from " + quoteSqlName(typeName));
}

function executeCommand(language, query) {
  globalResultset = null;
  updateGraphAppendButton();

  if (language != null) setEditorLanguage(language);
  else language = $("#inputLanguage").val();

  if (query != null) editor.setValue(query);
  else {
    query = editor.getSelection();
    if (query == null || query == "") query = editor.getValue();
  }

  let database = getCurrentDatabase();

  if (database == "") return;
  if (escapeHtml($("#inputLanguage").val()) == "") return;
  if (escapeHtml(query) == "") return;

  globalActivateTab("tab-query");
  // Run, so in the history: the text is not an unrun draft any more
  queryTabMarkClean();

  let activeTab = $("#tabs-command .active").attr("id");
  if (vecModeForLanguage(language) != null) executeSearchCommand();
  else if (chartIsPromQL(language)) executePromQLCommand();
  else if (activeTab == "tab-graph-sel") executeCommandGraph();
  else executeCommandTable();

  let queryHistory = getQueryHistory();

  for (index in queryHistory) {
    let q = queryHistory[index];
    if (q == null || (q.d == database && q.l == language && q.c == query)) {
      // RE-EXECUTED OLD QUERY, REMOVE OLD ENTRY AND INSERT AT THE TOP OF THE LIST
      queryHistory.splice(index, 1);
    }
  }

  // REMOVE OLD QUERIES
  while (queryHistory.length > 25) queryHistory.pop();

  queryHistory = [{ d: database, l: language, c: query, t: Date.now() }].concat(queryHistory);
  globalStorageSave("database.query.history", JSON.stringify(queryHistory));

  // Refresh history panel if visible
  if (activeSidebarPanel == "history") populateHistoryPanel();
}

// Live progress for long-running maintenance commands (issue #5372): while a matching command is in flight,
// poll the server's progress endpoint and render a small progress bar below the editor toolbar.
// #commandProgress is a static placeholder in query.html, kept outside the circular run button so its
// label/bar never overflow into it (it previously overlapped the button, see issue report).
// The timer and the progress belong to the run's tab: another tab showing never sees them, and a closed tab or a
// newer run of the same tab stops them.
function startCommandProgressMonitor(database, command, run) {
  // The maintenance commands that publish live progress in the operation registry (issues #5372, #5376).
  if (!/^\s*(check\s+database|rebuild\s+index|compact\s+index|backup\s+database|import\s+database)/i.test(command)) return;

  const tab = queryRunOwner(queryTabs, run);
  if (tab == null) return;

  stopCommandProgressMonitor(tab);

  tab.progress = { label: "", width: "0%" };
  if (tab.id === queryTabs.activeId) queryRunPaint(tab);

  tab.progressTimer = setInterval(function () {
    if (queryRunOwner(queryTabs, run) == null) {
      stopCommandProgressMonitor(tab);
      return;
    }

    jQuery
      .ajax({
        type: "GET",
        url: "api/v1/progress/" + encodeDatabaseName(database),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        if (queryRunOwner(queryTabs, run) == null) return;
        if (data.result == null || data.result.length == 0) return;

        // Deliberate limitation: only the oldest running operation is rendered (the endpoint returns all).
        let op = data.result[0];
        let pct = op.percentage >= 0 ? op.percentage : null;
        let label = escapeHtml(op.operation) + " [step " + op.stepIndex + "/" + op.totalSteps + "] " + escapeHtml(op.stepName) + (pct != null ? " - " + pct + "%" : "");

        tab.progress = { label: label, width: (pct != null ? pct : 100) + "%" };
        if (tab.id === queryTabs.activeId) queryRunPaint(tab);
      })
      .fail(function () {
        // The endpoint is unavailable (older server, auth change, network): stop polling instead of firing
        // a failing request every second until the command completes.
        stopCommandProgressMonitor(tab);
      });
  }, 1000);
}

function stopCommandProgressMonitor(tab) {
  if (tab == null) return;
  if (tab.progressTimer != null) {
    clearInterval(tab.progressTimer);
    tab.progressTimer = null;
  }
  tab.progress = null;
  if (tab.id === queryTabs.activeId) queryRunPaint(tab);
}

function executeCommandTable() {
  let database = getCurrentDatabase();
  let language = escapeHtml($("#inputLanguage").val());

  let command = editor.getSelection();
  if (command == null || command.length <= 4) command = editor.getValue();

  let limit = parseInt($("#inputLimit").val());
  let profileExecution = $("#profileCommand").prop("checked") ? "detailed" : "basic";

  let origin = queryErrorOrigin(command);
  queryErrorClear();
  const run = queryRunStart();
  startCommandProgressMonitor(database, command, run);

  let beginTime = new Date();

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: language,
        command: command,
        limit: limit,
        profileExecution: profileExecution,
        serializer: "studio",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      // The answer belongs to the tab that asked, which may have been closed, run again or left since
      const tab = queryRunOwner(queryTabs, run);
      if (tab == null) return;

      queryResultStore(tab, queryCommandResultParts(data, new Date() - beginTime));

      if (tab.id === queryTabs.activeId) {
        renderTable();
        queryChartResultChanged();
        splitViewResultChanged();
      }
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      const tab = queryRunOwner(queryTabs, run);
      if (tab == null) return;
      if (tab.id === queryTabs.activeId) queryErrorShow(jqXHR.responseText, command, origin);
      else queryTabNotifyError(tab, jqXHR.responseText);
    })
    .always(function (data) {
      queryRunFinish(run);
    });
}

/** What a command's response leaves in its tab: the result and the texts of the Json and Explain views. */
function queryCommandResultParts(data, elapsed) {
  return {
    result: data.result,
    countHtml: resultCountHtml(data, data.result.records.length),
    elapsed: String(elapsed),
    json: JSON.stringify(data, null, 2),
    explainText: data.explain != null ? data.explain : "No profiler data found",
    explainPlan: data.explainPlan || null,
    profileData: data.profile || null,
  };
}

/** The result view a graph command's answer lands on: the chart stays, rows with no vertices go to the table, the rest to the graph. */
function queryGraphAnswerView(currentView, result) {
  if (currentView == "tab-chart-sel") return currentView;
  if (result.vertices.length == 0 && result.records.length > 0) return "tab-table-sel";
  return "tab-graph-sel";
}

function executeCommandGraph() {
  let database = getCurrentDatabase();
  let language = escapeHtml($("#inputLanguage").val());

  let command = editor.getSelection();

  if (command == null || command.length <= 4) command = editor.getValue();

  let limit = parseInt($("#inputLimit").val());
  let profileExecution = $("#profileCommand").prop("checked") ? "detailed" : "basic";

  let origin = queryErrorOrigin(command);
  queryErrorClear();
  const run = queryRunStart();
  startCommandProgressMonitor(database, command, run);

  let beginTime = new Date();

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: language,
        command: command,
        limit: limit,
        profileExecution: profileExecution,
        serializer: "studio",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      const tab = queryRunOwner(queryTabs, run);
      if (tab == null) return;

      queryResultStore(tab, queryCommandResultParts(data, new Date() - beginTime));

      if (tab.id !== queryTabs.activeId) {
        // Not showing: the tab will show it on the view the answer belongs to, built when it is activated
        tab.view = queryGraphAnswerView(tab.view, data.result);
        return;
      }

      let activeTab = queryCurrentView();

      if (activeTab == "tab-chart-sel") queryChartResultChanged();
      else if (data.result.vertices.length == 0 && data.result.records.length > 0) {
        if (activeTab == "tab-table-sel") renderTable();
        else globalActivateTab("tab-table");
      } else {
        if (activeTab == "tab-graph-sel") renderGraph();
        else globalActivateTab("tab-graph");
      }

      splitViewResultChanged();

      // FORCE RESET OF THE SEARCH FIELD
      $("#inputGraphSearch").val("");
      graphFinderReset();
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      const tab = queryRunOwner(queryTabs, run);
      if (tab == null) return;
      if (tab.id === queryTabs.activeId) queryErrorShow(jqXHR.responseText, command, origin);
      else queryTabNotifyError(tab, jqXHR.responseText);
    })
    .always(function (data) {
      queryRunFinish(run);
    });
}

function fetchSchemaTypes(callback) {
  let database = getCurrentDatabase();
  if (database == null || database == "") return;

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/query/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: "sql",
        command: "select from schema:types",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      globalSchemaTypes = data.result;
      if (callback)
        callback(data.result);
      populateQuerySidebar();
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    })
    .always(function (data) {
      $("#executeSpinner").hide();
    });
}

// The single place where a schema object name is spelled into an HTML attribute (issue #5580). An inline
// onclick nests three contexts - HTML attribute, JS string literal, handler argument - and escapes only the
// first, so a name holding a double quote decodes back to `"` and breaks out of the JS string. A data-*
// attribute has one context: the value is HTML-escaped once and read back through dataset, which the browser
// returns as a plain string with no further interpretation. `parent` carries the owning type for the actions
// that need two names (drop-property, drop-index).
//
// `action` is deliberately not escaped: it is always a string literal chosen from the registries below,
// never a runtime value. `name` and `parent` are the untrusted halves. The "every emitted data-action is
// covered by a dispatch registry" test fails at CI if a caller ever passes something else.
function schemaActionAttrs(action, name, parent) {
  let attrs = " data-action='" + action + "' data-name='" + escapeHtml(name) + "'";
  if (parent != null) attrs += " data-parent='" + escapeHtml(parent) + "'";
  return attrs;
}

function renderTypeLink(typeName) {
  return "<a class='link' href='#'" + schemaActionAttrs("show-type-detail", typeName) + ">" + escapeHtml(typeName) + "</a>";
}

// A LIGHTWEIGHT edge type keeps its edges inside the two vertices and allocates no record, so its record count is 0
// however many edges the graph holds. Showing that 0 as the type's size reads as "nothing was loaded" (issue #7477),
// so the badge says what the type is instead of counting records it can never have.
const LIGHTWEIGHT_EDGE_HINT = "LIGHTWEIGHT: edges are stored inside the vertices, so this type keeps no records. "
  + "Query them with SELECT FROM <type> or by traversing the vertices.";

// A section header sums each type's record count for a rough total. A LIGHTWEIGHT edge type reports 0
// records by construction (see LIGHTWEIGHT_EDGE_HINT above), so a section that contains one is a lower
// bound, not the true count - marked with a trailing "+" rather than shown as if it were exact.
function formatSectionTotal(items) {
  let total = 0;
  let hasLightweight = false;
  for (let j = 0; j < items.length; j++) {
    total += (items[j].records || 0);
    if (items[j].lightweight === true) hasLightweight = true;
  }
  return total.toLocaleString() + (hasLightweight ? "+" : "");
}

function renderTypeSidebarBadge(row, color, action) {
  let name = escapeHtml(row.name);
  let lightweight = row.lightweight === true;
  let records = (row.records || 0).toLocaleString();
  let count = lightweight ? "lightweight" : records;
  // Escaped once, off the raw name: building the title from `name` and escaping the result would escape the type
  // name twice and show a tooltip reading "A&amp;B" for a type called "A&B".
  let title = escapeHtml(lightweight ? row.name + " - " + LIGHTWEIGHT_EDGE_HINT : row.name + " (" + records + " records)");
  return (
    "<a class='sidebar-badge' href='#' style='background-color: " + color + "'" +
    schemaActionAttrs(action, row.name) +
    " title='" + title + "'>" +
    "<span class='sidebar-badge-name'>" + name + "</span>" +
    "<span class='sidebar-badge-count'>" + count + "</span>" +
    "</a>"
  );
}

function renderTypeQuickActions(row) {
  let html = "<button class='btn btn-sm db-action-btn'" + schemaActionAttrs("browse-records", row.name) + "><i class='fa fa-table'></i> Browse records</button>";
  if (row.type == "vertex")
    html += "<button class='btn btn-sm db-action-btn'" + schemaActionAttrs("browse-records-with-connections", row.name) + "><i class='fa fa-project-diagram'></i> With connections</button>";
  html += "<button class='btn btn-sm db-action-btn'" + schemaActionAttrs("count-records", row.name) + "><i class='fa fa-calculator'></i> Count records</button>";
  html += "<button class='btn btn-sm db-action-btn db-action-btn-danger'" + schemaActionAttrs("drop-type", row.name) + "><i class='fa fa-trash'></i> Drop Type</button>";
  return html;
}

function renderMaterializedViewQuickActions(view) {
  return (
    "<button class='btn btn-sm db-action-btn'" + schemaActionAttrs("refresh-materialized-view", view.name) + "><i class='fa fa-sync'></i> Refresh Now</button>" +
    "<button class='btn btn-sm db-action-btn'" + schemaActionAttrs("browse-records", view.name) + "><i class='fa fa-table'></i> Browse Records</button>" +
    "<button class='btn btn-sm db-action-btn'" + schemaActionAttrs("alter-materialized-view", view.name) + "><i class='fa fa-pen'></i> Alter Refresh Mode</button>" +
    "<button class='btn btn-sm db-action-btn db-action-btn-danger'" + schemaActionAttrs("drop-materialized-view", view.name) + "><i class='fa fa-trash'></i> Drop View</button>"
  );
}

// Delegated handlers for the schema actions emitted by schemaActionAttrs(). The registry doubles as the
// allowlist: an unknown data-action falls through untouched, which is what lets studio-security.js keep its
// own document-level handlers. Values are read from dataset, never from jQuery's .data(): schema names may
// look numeric or boolean ("123", "true") and .data() would coerce those away from the string the SQL layer
// expects.
//
// Note for anyone adding a control elsewhere in Studio: because the dispatch is bound to document, the
// data-action values below form a page-wide namespace. Reusing one of these names for an unrelated control
// anywhere in the DOM would route its clicks here as well, so pick a distinct value (or a distinct
// container-scoped handler) rather than a name that already appears in either registry.
var schemaClickActions = {
  "show-type-detail": function (d) { showTypeDetail(d.name); },
  "browse-type": function (d) { browseType(d.name); },
  "browse-records": function (d) { browseRecords(d.name); },
  "browse-records-with-connections": function (d) { browseRecordsWithConnections(d.name); },
  "count-records": function (d) { countRecords(d.name); },
  "create-property": function (d) { createProperty(d.name); },
  "create-index": function (d) { createIndex(d.name); },
  "drop-type": function (d) { dropType(d.name); },
  "drop-property": function (d) { dropProperty(d.parent, d.name); },
  "drop-index": function (d) { dropIndex(d.name, d.parent); },
  "run-repartition": function (d) { runRepartition(d.name); },
  "show-materialized-view-detail": function (d) { showMaterializedViewDetail(d.name); },
  "refresh-materialized-view": function (d) { refreshMaterializedView(d.name); },
  "alter-materialized-view": function (d) { alterMaterializedView(d.name); },
  "drop-materialized-view": function (d) { dropMaterializedView(d.name); },
  "show-gav-detail": function (d) { showGavDetail(d.name); },
  "rebuild-gav": function (d) { rebuildGav(d.name); },
  "drop-gav": function (d) { dropGav(d.name); }
};

var schemaChangeActions = {
  "alter-gav-update-mode": function (d, value) { alterGavUpdateMode(d.name, value); }
};

$(document).ready(function () {
  $(document).on("click", "[data-action]", function (e) {
    let handler = schemaClickActions[this.dataset.action];
    if (handler == null) return;
    e.preventDefault();
    handler(this.dataset);
  });

  $(document).on("change", "[data-action]", function () {
    let handler = schemaChangeActions[this.dataset.action];
    if (handler == null) return;
    handler(this.dataset, this.value);
  });
});

function displaySchema(onReady) {
  // The schema is being rebuilt and the pane may be reset: stop a materialized view polling into it (issue #7124).
  stopMaterializedViewAutoRefresh();

  fetchSchemaTypes(function (types) {
    // Build sub-types map
    let subTypes = {};
    for (let i in types) {
      let row = types[i];
      for (let ptidx in row.parentTypes) {
        let pt = row.parentTypes[ptidx];
        if (subTypes[pt] == null) subTypes[pt] = [];
        subTypes[pt].push(row.name);
      }
    }

    // Store for later use by showTypeDetail
    window._schemaSubTypes = subTypes;
    window._schemaTypes = types;

    // Group types by category
    let groups = { vertex: [], edge: [], document: [], timeseries: [] };
    for (let i in types) {
      let row = types[i];
      let cat = row.type == "vertex" ? "vertex" : (row.type == "edge" ? "edge" : (row.type == "t" ? "timeseries" : "document"));
      groups[cat].push(row);
    }

    // Render badge sidebar
    let sections = [
      { key: "vertex",     label: "Vertices",    icon: "fa-circle-nodes" },
      { key: "edge",       label: "Edges",        icon: "fa-right-left" },
      { key: "document",   label: "Documents",    icon: "fa-file-lines" },
      { key: "timeseries", label: "TimeSeries",   icon: "fa-chart-line" }
    ];

    let html = "";
    let palette = sidebarBadgeColors;

    for (let s = 0; s < sections.length; s++) {
      let sec = sections[s];
      let items = groups[sec.key];

      html += "<div class='sidebar-section'>";
      html += "<div class='sidebar-section-header'><i class='fa " + sec.icon + "'></i> " + sec.label + " <span class='sidebar-count'>(" + formatSectionTotal(items) + ")</span>";
      if (sec.key == "timeseries")
        html += "<span class='sidebar-section-header-actions'><button" + studioAction("createTimeSeriesType") + " data-prevent-default title='Create timeseries type'><i class='fa fa-plus'></i></button></span>";
      else
        html += "<span class='sidebar-section-header-actions'><button" + studioAction("createType", [sec.key]) + " data-prevent-default title='Create " + sec.key + " type'><i class='fa fa-plus'></i></button></span>";
      html += "</div>";
      html += "<div class='sidebar-badges'>";

      let colors = palette[sec.key];
      for (let j = 0; j < items.length; j++) {
        let row = items[j];
        let color = colors[j % colors.length];
        globalSidebarTypeColors[row.name] = color;
        html += renderTypeSidebarBadge(row, color, "show-type-detail");
      }

      html += "</div></div>";
    }

    // Fetch OLAP views (materialized views + graph analytical views) and append to sidebar
    fetchMaterializedViews(function (views) {
      fetchGraphAnalyticalViews(function (gavs) {
        html += "<div class='sidebar-section'>";
        html += "<div class='sidebar-section-header'><i class='fa fa-cube'></i> OLAP</div>";
        html += renderMaterializedViewsSidebarBadges(views || [], false);
        html += renderGavSidebarBadges(gavs || [], false);
        html += "</div>";
        $("#dbTypeBadges").html(html);
        filterTypeSidebar("dbTypeBadges");
        if (onReady) onReady();
      });
    });

    if (!onReady) {
      // Reset detail panel
      $("#dbTypeDetail").html("<div class='db-type-empty'><i class='fa fa-database' style='font-size: 2rem; color: #ddd; margin-bottom: 12px; display: block;'></i>Select a type from the sidebar to view its schema.</div>");
    }
  });
}

function showTypeDetail(typeName) {
  // The detail pane is about to belong to this type: stop a materialized view still polling into it (issue #7124).
  stopMaterializedViewAutoRefresh();

  let types = window._schemaTypes;
  let subTypes = window._schemaSubTypes;
  if (!types) return;

  let row = null;
  for (let i in types)
    if (types[i].name == typeName) { row = types[i]; break; }
  if (row == null) return;

  // Mark active badge
  $("#dbTypeBadges .sidebar-badge").removeClass("db-badge-active");
  $("#dbTypeBadges .sidebar-badge").each(function () {
    if ($(this).find(".sidebar-badge-name").text() == typeName)
      $(this).addClass("db-badge-active");
  });

  let catLabel = row.type == "vertex" ? "Vertex" : (row.type == "edge" ? "Edge" : (row.type == "t" ? "TimeSeries" : "Document"));
  let catColor = row.type == "vertex" ? "#1d4ed8" : (row.type == "edge" ? "#c2410c" : (row.type == "t" ? "#be185d" : "#15803d"));

  let html = "";
  html += "<div class='d-flex align-items-center gap-3 mb-3'>";
  html += "<h4 style='margin:0;'>" + escapeHtml(row.name) + "</h4>";
  html += "<span class='db-type-category-badge' style='background-color:" + catColor + ";'>" + catLabel + "</span>";
  if (row.lightweight === true)
    html += "<span class='badge bg-warning text-dark' title='" + escapeHtml(LIGHTWEIGHT_EDGE_HINT) + "'>LIGHTWEIGHT</span>";
  else
    html += "<span style='color:#888; font-size:0.9rem;'>" + (row.records || 0).toLocaleString() + " records</span>";
  if (row.bucketSelectionStrategy && row.bucketSelectionStrategy != "round-robin") {
    html += "<span class='badge bg-info' title='Bucket selection strategy: " + escapeHtml(row.bucketSelectionStrategy) + "'>"
         + escapeHtml(row.bucketSelectionStrategy) + "</span>";
  }
  html += "</div>";

  // Partition-mapping-stale banner (issue #4087). Surfaced when a schema mutation invalidated
  // the partition modulus; the planner suppresses partition-aware bucket pruning until cleared.
  // The "Run repartition" button issues `REBUILD TYPE <name> WITH repartition = true` and
  // refreshes the schema view on completion. Records are SAFE while the flag is true (queries
  // fan out and stay correct), but the optimisation is off until the rebuild runs.
  if (row.needsRepartition === true) {
    html += "<div class='alert alert-warning d-flex align-items-center justify-content-between' role='alert' style='margin-bottom:14px;'>";
    html += "  <div>";
    html += "    <i class='fa fa-triangle-exclamation me-2'></i>";
    html += "    <strong>Partition mapping is stale.</strong> ";
    html += "    A bucket was added/dropped or the strategy changed; partition-aware query pruning is suppressed for this type. ";
    html += "    Queries remain correct but lose the optimisation until a repartition rebuild runs.";
    html += "  </div>";
    html += "  <button class='btn btn-sm btn-warning'" + schemaActionAttrs("run-repartition", row.name) + ">";
    html += "    <i class='fa fa-rotate'></i> Run Repartition";
    html += "  </button>";
    html += "</div>";
  }

  // Parent types
  if (row.parentTypes && row.parentTypes.length > 0 && row.parentTypes[0] != "") {
    html += "<div class='db-type-meta'>Super Types: ";
    for (let ptidx in row.parentTypes) {
      if (ptidx > 0) html += ", ";
      html += renderTypeLink(row.parentTypes[ptidx]);
    }
    html += "</div>";
  }

  // Sub types
  let typeSubTypes = subTypes[row.name];
  if (typeSubTypes != null && typeSubTypes.length > 0) {
    html += "<div class='db-type-meta'>Sub Types: ";
    for (let stidx in typeSubTypes) {
      if (stidx > 0) html += ", ";
      html += renderTypeLink(typeSubTypes[stidx]);
    }
    html += "</div>";
  }

  // TimeSeries columns section
  if (row.type == "t" && row.tsColumns && row.tsColumns.length > 0) {
    html += "<div class='db-detail-section'>";
    html += "<h6><i class='fa fa-chart-line'></i> TimeSeries Columns</h6>";
    html += "<div class='table-responsive'>";
    html += "<table class='table table-sm db-detail-table'>";
    html += "<thead><tr><th>Name</th><th>Data Type</th><th>Role</th></tr></thead><tbody>";
    for (let c = 0; c < row.tsColumns.length; c++) {
      let col = row.tsColumns[c];
      let roleBadge = col.role == "TIMESTAMP" ? "<span class='badge bg-primary'>TIMESTAMP</span>" :
                      (col.role == "TAG" ? "<span class='badge bg-warning text-dark'>TAG</span>" :
                       "<span class='badge bg-success'>FIELD</span>");
      html += "<tr><td>" + escapeHtml(col.name) + "</td><td>" + escapeHtml(col.dataType || "") + "</td><td>" + roleBadge + "</td></tr>";
    }
    html += "</tbody></table></div>";

    // TimeSeries configuration
    html += "<div class='mt-2' style='font-size:0.85rem; color:#888;'>";
    if (row.shardCount != null)
      html += "<span class='me-3'>Shards: <strong>" + row.shardCount + "</strong></span>";
    if (row.retentionMs != null && row.retentionMs > 0)
      html += "<span class='me-3'>Retention: <strong>" + formatTsDuration(row.retentionMs) + "</strong></span>";
    if (row.compactionBucketIntervalMs != null && row.compactionBucketIntervalMs > 0)
      html += "<span class='me-3'>Compaction Interval: <strong>" + formatTsDuration(row.compactionBucketIntervalMs) + "</strong></span>";
    html += "</div>";
    html += "</div>";
  }

  // Properties section (skip for timeseries — already shown in TimeSeries Columns)
  if (row.type != "t") {
    html += "<div class='db-detail-section'>";
    html += "<div class='d-flex align-items-center justify-content-between mb-2'>";
    html += "<h6 class='mb-0'><i class='fa fa-list'></i> Properties</h6>";
    html += "<button class='btn btn-sm btn-outline-primary'" + schemaActionAttrs("create-property", row.name) + "><i class='fa fa-plus'></i> Add Property</button>";
    html += "</div>";
    let propHtml = renderProperties(row, types);
    if (propHtml == "") {
      html += "<p class='text-muted' style='font-size:0.85rem;'>No properties defined.</p>";
    } else {
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>Name</th><th>Defined In</th><th>Type</th><th>Storage</th><th>Mandatory</th><th>Not Null</th><th>Hidden</th><th>Read Only</th><th>Default</th><th>Min</th><th>Max</th><th>Regexp</th><th>Indexes</th><th>Actions</th></tr></thead>";
      html += "<tbody>" + propHtml + "</tbody></table></div>";
    }
    html += "</div>";
  }

  // Indexes section
  if (row.type != "t") {
    html += "<div class='db-detail-section'>";
    html += "<div class='d-flex align-items-center justify-content-between mb-2'>";
    html += "<h6 class='mb-0'><i class='fa fa-bolt'></i> Indexes</h6>";
    html += "<button class='btn btn-sm btn-outline-primary'" + schemaActionAttrs("create-index", row.name) + "><i class='fa fa-plus'></i> Add Index</button>";
    html += "</div>";
    let idxHtml = renderIndexes(row, types);
    if (idxHtml != "") {
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>Name</th><th>Defined In</th><th>Properties</th><th>Type</th><th>Unique</th><th>Automatic</th><th>Actions</th></tr></thead>";
      html += "<tbody>" + idxHtml + "</tbody></table></div>";
    } else {
      html += "<p class='text-muted' style='font-size:0.85rem;'>No indexes defined.</p>";
    }
    html += "</div>";
  } else {
    let idxHtml = renderIndexes(row, types);
    if (idxHtml != "") {
      html += "<div class='db-detail-section'>";
      html += "<h6><i class='fa fa-bolt'></i> Indexes</h6>";
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>Name</th><th>Defined In</th><th>Properties</th><th>Type</th><th>Unique</th><th>Automatic</th><th>Actions</th></tr></thead>";
      html += "<tbody>" + idxHtml + "</tbody></table></div>";
      html += "</div>";
    }
  }

  // TimeSeries diagnostics section
  if (row.type == "t") {
    html += "<div class='db-detail-section'>";
    html += "<h6><i class='fa fa-stethoscope'></i> TimeSeries Diagnostics</h6>";

    // Global stats
    html += "<div class='row mb-3'>";
    html += "<div class='col-md-3'><div class='card'><div class='card-body py-2 px-3'><small class='text-muted'>Total Samples</small><div style='font-size:1.2rem;font-weight:600;'>" + (row.records || 0).toLocaleString() + "</div></div></div></div>";
    html += "<div class='col-md-3'><div class='card'><div class='card-body py-2 px-3'><small class='text-muted'>Shards</small><div style='font-size:1.2rem;font-weight:600;'>" + (row.shardCount || 1) + "</div></div></div></div>";
    html += "<div class='col-md-3'><div class='card'><div class='card-body py-2 px-3'><small class='text-muted'>Time Range (min)</small><div style='font-size:1.0rem;font-weight:600;'>" + (row.globalMinTimestamp != null ? formatTsTimestamp(row.globalMinTimestamp) : "—") + "</div></div></div></div>";
    html += "<div class='col-md-3'><div class='card'><div class='card-body py-2 px-3'><small class='text-muted'>Time Range (max)</small><div style='font-size:1.0rem;font-weight:600;'>" + (row.globalMaxTimestamp != null ? formatTsTimestamp(row.globalMaxTimestamp) : "—") + "</div></div></div></div>";
    html += "</div>";

    // Configuration
    html += "<h6 style='font-size:0.82rem;margin-top:12px;'>Configuration</h6>";
    html += "<div class='table-responsive'>";
    html += "<table class='table table-sm db-detail-table'>";
    html += "<tbody>";
    html += "<tr><td style='width:200px;'>Timestamp Column</td><td><code>" + escapeHtml(row.timestampColumn || "ts") + "</code></td></tr>";
    html += "<tr><td>Retention</td><td>" + (row.retentionMs > 0 ? formatTsDuration(row.retentionMs) : "<span class='text-muted'>unlimited</span>") + "</td></tr>";
    html += "<tr><td>Compaction Interval</td><td>" + (row.compactionBucketIntervalMs > 0 ? formatTsDuration(row.compactionBucketIntervalMs) : "<span class='text-muted'>none</span>") + "</td></tr>";
    html += "</tbody></table></div>";

    // Downsampling tiers
    if (row.downsamplingTiers && row.downsamplingTiers.length > 0) {
      html += "<h6 style='font-size:0.82rem;margin-top:12px;'>Downsampling Tiers</h6>";
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>After</th><th>Granularity</th></tr></thead><tbody>";
      for (let d = 0; d < row.downsamplingTiers.length; d++) {
        let tier = row.downsamplingTiers[d];
        html += "<tr><td>" + formatTsDuration(tier.afterMs) + "</td><td>" + formatTsDuration(tier.granularityMs) + "</td></tr>";
      }
      html += "</tbody></table></div>";
    }

    // Per-shard stats
    if (row.shards && row.shards.length > 0) {
      html += "<h6 style='font-size:0.82rem;margin-top:12px;'>Shard Details</h6>";
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>Shard</th><th>Sealed Blocks</th><th>Sealed Samples</th><th>Mutable Samples</th><th>Total Samples</th><th>Min Timestamp</th><th>Max Timestamp</th></tr></thead><tbody>";
      for (let s = 0; s < row.shards.length; s++) {
        let sh = row.shards[s];
        if (sh.error) {
          html += "<tr><td>" + sh.shard + "</td><td colspan='6' class='text-danger'>" + escapeHtml(sh.error) + "</td></tr>";
        } else {
          html += "<tr>";
          html += "<td>" + sh.shard + "</td>";
          html += "<td>" + (sh.sealedBlocks || 0).toLocaleString() + "</td>";
          html += "<td>" + (sh.sealedSamples || 0).toLocaleString() + "</td>";
          html += "<td>" + (sh.mutableSamples || 0).toLocaleString() + "</td>";
          html += "<td><strong>" + (sh.totalSamples || 0).toLocaleString() + "</strong></td>";
          html += "<td>" + (sh.minTimestamp != null ? formatTsTimestamp(sh.minTimestamp) : (sh.mutableMinTimestamp != null ? formatTsTimestamp(sh.mutableMinTimestamp) : "—")) + "</td>";
          html += "<td>" + (sh.maxTimestamp != null ? formatTsTimestamp(sh.maxTimestamp) : (sh.mutableMaxTimestamp != null ? formatTsTimestamp(sh.mutableMaxTimestamp) : "—")) + "</td>";
          html += "</tr>";
        }
      }
      html += "</tbody></table></div>";
    }

    html += "</div>";
  }

  // Actions section
  html += "<div class='db-detail-section'>";
  html += "<h6><i class='fa fa-play-circle'></i> Quick Actions</h6>";
  html += "<div class='d-flex flex-wrap gap-2'>";
  html += renderTypeQuickActions(row);
  html += "</div>";
  html += "</div>";

  $("#dbTypeDetail").html(html);
}

// The badges (and the graph nodes that reuse these colors) carry white text, so every entry must keep at least the
// WCAG AA 4.5:1 contrast against #fff (issue #15369). test/badge-contrast.test.js checks each one.
var sidebarBadgeColors = {
  vertex:   ["#1d4ed8", "#0369a1", "#4f46e5", "#7c3aed", "#0e7490", "#1e40af", "#4338ca", "#075985"],
  edge:     ["#c2410c", "#b45309", "#dc2626", "#be123c", "#9a3412", "#92400e", "#b91c1c", "#9f1239"],
  document: ["#15803d", "#047857", "#0f766e", "#065f46", "#166534", "#115e59", "#14532d", "#064e3b"],
  materializedView: ["#9333ea", "#7e22ce", "#7c3aed", "#6d28d9", "#a21caf", "#5b21b6", "#6b21a8", "#86198f"],
  timeseries: ["#be185d", "#9d174d", "#a21caf", "#86198f", "#831843", "#c026d3", "#701a75", "#be123c"]
};

function populateQuerySidebar() {
  let container = $("#queryOverviewTypes");
  if (container.length == 0) return;

  if (globalSchemaTypes == null || globalSchemaTypes.length == 0) {
    container.html("<div class='sidebar-empty'>No types defined.<br><small>Create vertex or document types to see them here.</small></div>");
    filterTypeSidebar("queryOverviewTypes");
    return;
  }

  let groups = { vertex: [], edge: [], document: [], timeseries: [] };

  for (let i in globalSchemaTypes) {
    let row = globalSchemaTypes[i];
    let cat = row.type == "vertex" ? "vertex" : (row.type == "edge" ? "edge" : (row.type == "t" ? "timeseries" : "document"));
    groups[cat].push(row);
  }

  let html = "";
  let sections = [
    { key: "vertex",     label: "Vertices",    icon: "fa-circle-nodes" },
    { key: "edge",       label: "Edges",        icon: "fa-right-left" },
    { key: "document",   label: "Documents",    icon: "fa-file-lines" },
    { key: "timeseries", label: "TimeSeries",   icon: "fa-chart-line" }
  ];

  for (let s = 0; s < sections.length; s++) {
    let sec = sections[s];
    let items = groups[sec.key];
    if (items.length == 0) continue;

    let totalFormatted = formatSectionTotal(items);
    html += "<div class='sidebar-section'>";
    html += "<div class='sidebar-section-header'><i class='fa " + sec.icon + "'></i> " + sec.label + " <span class='sidebar-count'>(" + totalFormatted + ")</span></div>";
    html += "<div class='sidebar-badges'>";

    let palette = sidebarBadgeColors[sec.key];
    for (let j = 0; j < items.length; j++) {
      let row = items[j];
      let color = palette[j % palette.length];
      globalSidebarTypeColors[row.name] = color;
      html += renderTypeSidebarBadge(row, color, "browse-type");
    }

    html += "</div></div>";
  }

  // Fetch OLAP views (materialized views + graph analytical views) for query sidebar
  fetchMaterializedViews(function(views) {
    fetchGraphAnalyticalViews(function(gavs) {
      let finalHtml = html;
      if ((views && views.length > 0) || (gavs && gavs.length > 0)) {
        finalHtml += "<div class='sidebar-section'>";
        finalHtml += "<div class='sidebar-section-header'><i class='fa fa-cube'></i> OLAP</div>";
        finalHtml += renderMaterializedViewsSidebarBadges(views || [], true);
        finalHtml += renderGavSidebarBadges(gavs || [], true);
        finalHtml += "</div>";
      }
      container.html(finalHtml);
      filterTypeSidebar("queryOverviewTypes");
    });
  });
}

function refreshQuerySidebar() {
  globalSchemaTypes = null;
  fetchSchemaTypes();
}

// Type filter of the two type sidebars (issue #6550): a schema with a thousand types or more is unreadable as a wall of
// badges, so a text box above each list hides the badges whose name does not contain what was typed. Each entry maps the
// container the badges are rendered into to its filter box and to the line that says how many badges match.
//
// The filter only hides the badges already in the page: it neither re-renders them nor asks the server anything, so a
// keystroke costs one pass over the badges. The boxes are static markup outside the containers, so what was typed
// survives the containers being rebuilt (Refresh, a type created or dropped, another database selected), and the
// functions that rebuild them call filterTypeSidebar() again once the new badges are in.
var TYPE_SIDEBAR_FILTERS = {
  dbTypeBadges: { input: "dbTypeFilter", status: "dbTypeFilterStatus" },
  queryOverviewTypes: { input: "queryTypeFilter", status: "queryTypeFilterStatus" }
};

function filterTypeSidebar(containerId) {
  let config = TYPE_SIDEBAR_FILTERS[containerId];
  if (config == null) return;
  let input = document.getElementById(config.input);
  let filter = input != null ? input.value : "";
  let result = applyTypeSidebarFilter(document.getElementById(containerId), filter);
  let status = document.getElementById(config.status);
  // textContent, never markup: the filter is whatever was typed.
  if (status != null) status.textContent = typeSidebarFilterStatus(result, filter);
}

function normalizeTypeSidebarFilter(filter) {
  return filter == null ? "" : String(filter).trim().toLowerCase();
}

// `needle` is already normalized. A case-insensitive substring match on the name alone, never on the record count the
// badge also shows, so typing "12" does not keep every type holding 12 records.
function typeNameMatchesFilter(name, needle) {
  return needle === "" || String(name).toLowerCase().indexOf(needle) >= 0;
}

// Shows the badges of `container` whose name matches `filter` and hides the others, then hides what is left empty: a
// section with no match, and inside the OLAP section the header of a group (materialized views, graph analytical views)
// with no match. An empty filter shows everything again, empty sections included, since those carry the buttons that
// create a type. The name is read back from the badge's text, so it is the type's real name whatever escaping the markup
// needed. Returns how many badges matched out of how many there are.
function applyTypeSidebarFilter(container, filter) {
  const HIDDEN = "sidebar-filter-hidden";
  let result = { matched: 0, total: 0 };
  if (container == null) return result;

  let needle = normalizeTypeSidebarFilter(filter);
  let filtering = needle !== "";
  let sections = container.querySelectorAll(".sidebar-section");
  for (let s = 0; s < sections.length; s++) {
    let section = sections[s];
    let sectionMatched = 0;
    let groupHeader = null;
    let children = section.children;
    for (let c = 0; c < children.length; c++) {
      let child = children[c];
      if (child.classList.contains("sidebar-subsection-header")) {
        // Hidden until a badge of its group matches; a group with no badge at all has nothing to match.
        groupHeader = child;
        groupHeader.classList.toggle(HIDDEN, filtering);
      } else if (child.classList.contains("sidebar-badges")) {
        let badges = child.querySelectorAll(".sidebar-badge");
        let groupMatched = 0;
        for (let b = 0; b < badges.length; b++) {
          let badge = badges[b];
          let nameEl = badge.querySelector(".sidebar-badge-name");
          let matches = typeNameMatchesFilter(nameEl != null ? nameEl.textContent : badge.textContent, needle);
          badge.classList.toggle(HIDDEN, !matches);
          if (matches) groupMatched++;
        }
        child.classList.toggle(HIDDEN, filtering && groupMatched === 0);
        if (groupHeader != null && groupMatched > 0) groupHeader.classList.remove(HIDDEN);
        groupHeader = null;
        result.total += badges.length;
        result.matched += groupMatched;
        sectionMatched += groupMatched;
      }
    }
    section.classList.toggle(HIDDEN, filtering && sectionMatched === 0);
  }
  return result;
}

function typeSidebarFilterStatus(result, filter) {
  if (normalizeTypeSidebarFilter(filter) === "") return "";
  if (result.matched === 0) return "No match";
  return result.matched.toLocaleString() + " of " + result.total.toLocaleString() + " match";
}

function findTypeInResult(name, results) {
  for (i in results) if (results[i].name == name) return results[i];
  return null;
}

function renderProperties(row, results) {
  let panelHtml = "";

  for (let k in row.properties) {
    let property = row.properties[k];
    panelHtml += "<tr><td>" + property.name + "</td><td>" + row.name + "</td><td>" + property.type + "</td>";

    // Storage cell: External properties show a purple badge with the paired bucket(s) in the tooltip so the user
    // immediately sees that the value lives outside the primary record and where to find it on disk.
    if (property.external) {
      let pairs = [];
      if (row.externalBuckets) {
        for (let primary in row.externalBuckets)
          pairs.push(escapeHtml(primary) + " \u2192 " + escapeHtml(row.externalBuckets[primary]));
      }
      let tooltip = pairs.length > 0
        ? "Value stored in paired external bucket(s): " + pairs.join(", ")
        : "Value stored in a paired external bucket";
      // Compression policy lives on the property; only emitted by schema:types when not 'none'.
      let cmpLabel = "";
      if (property.compression) {
        tooltip += ". Compression: " + property.compression;
        cmpLabel = " <small class='text-muted'>(" + escapeHtml(property.compression) + ")</small>";
      }
      panelHtml += "<td><span class='badge bg-info' title='" + escapeHtml(tooltip) + "'><i class='fa fa-external-link-alt'></i> External</span>" + cmpLabel + "</td>";
    } else {
      panelHtml += "<td><span class='text-muted' style='font-size:0.85rem;' title='Value stored inline in the record'>Inline</span></td>";
    }

    panelHtml += "<td>" + (property.mandatory ? true : false) + "</td>";
    panelHtml += "<td>" + (property.notNull ? true : false) + "</td>";
    panelHtml += "<td>" + (property.hidden ? true : false) + "</td>";
    panelHtml += "<td>" + (property.readOnly ? true : false) + "</td>";
    // Escaped like the compression/tooltip cells above: these four are free-form schema text (a DEFAULT is now the
    // SQL expression's own source, and a REGEXP is arbitrary), so they cannot be interpolated into the row markup raw.
    panelHtml += "<td>" + (property["default"] != null ? escapeHtml(property["default"]) : "") + "</td>";
    panelHtml += "<td>" + (property.min != null ? escapeHtml(property.min) : "") + "</td>";
    panelHtml += "<td>" + (property.max != null ? escapeHtml(property.max) : "") + "</td>";
    panelHtml += "<td>" + (property.regexp != null ? escapeHtml(property.regexp) : "") + "</td>";

    let totalIndexes = 0;
    if (row.indexes != null && row.indexes.length > 0) {
      for (i in row.indexes) {
        if (row.indexes[i].properties.includes(property.name)) ++totalIndexes;
      }
    }

    panelHtml += "<td>" + (totalIndexes > 0 ? totalIndexes : "None") + "</td>";
    panelHtml +=
      "<td><button class='btn btn-sm db-action-btn db-action-btn-danger'" +
      schemaActionAttrs("drop-property", property.name, row.name) +
      "><i class='fa fa-minus'></i> Drop Property</button></td></tr>";

    if (property.custom != null && Object.keys(property.custom).length > 0) {
      panelHtml += "<td></td>";
      panelHtml += "<td colspan='11'><b>Custom Properties</b><br>";
      panelHtml += "<div class='table-responsive'>";
      panelHtml += "<table style='width: 100%'>";
      for (c in property.custom) panelHtml += "<tr><td width='30%'>" + c + "</td><td width='70%'>" + property.custom[c] + "</td></tr>";
      panelHtml += "</table></div></td>";
    }
  }

  if (row.parentTypes != "") {
    for (ptidx in row.parentTypes) {
      let pt = row.parentTypes[ptidx];
      let type = findTypeInResult(pt, results);
      panelHtml += renderProperties(type, results);
    }
  }

  return panelHtml;
}

function renderIndexes(row, results, seen) {
  let panelHtml = "";

  if (seen == null) seen = {};

  for (let k in row.indexes) {
    let index = row.indexes[k];
    if (seen[index.name]) continue;
    seen[index.name] = true;
    // An index whose on-disk layout predates a change the engine cannot apply in place keeps working, so this is
    // advice, not an error: the reason arrives as `upgradeWarning` and the remedy is always REBUILD INDEX.
    let indexWarning = index.upgradeWarning
      ? "<i class='fa fa-exclamation-triangle text-warning me-1' title='" +
        escapeHtml(index.upgradeWarning) +
        " - run: REBUILD INDEX `" +
        escapeHtml(index.name) +
        "`'></i>"
      : "";
    panelHtml += "<tr><td>" + indexWarning + index.name + "</td><td>" + index.typeName + "</td>";
    panelHtml += "<td>" + index.properties + "</td>";
    panelHtml += "<td>" + index.type + "</td>";

    panelHtml += "<td>" + (index.unique ? true : false) + "</td>";
    panelHtml += "<td>" + (index.automatic ? true : false) + "</td>";
    panelHtml += "<td><button class='btn btn-sm db-action-btn db-action-btn-danger'" + schemaActionAttrs("drop-index", index.name, row.name) + "><i class='fa fa-minus'></i> Drop Index</button></td></tr>";
  }

  // Recurse into parent types so inherited indexes appear in the child type detail (issue #4140).
  // The backend's schema:types serializer uses getAllIndexes(false), which only returns indexes
  // directly defined on the type; we walk the parent chain client-side to show ancestor indexes.
  // The "Defined In" column is filled from index.typeName so inherited rows still point at the
  // owning ancestor. Diamond inheritance is deduplicated by index name via the seen map.
  if (row.parentTypes && row.parentTypes.length > 0 && row.parentTypes[0] != "") {
    for (let ptidx in row.parentTypes) {
      let pt = row.parentTypes[ptidx];
      let type = findTypeInResult(pt, results);
      if (type != null)
        panelHtml += renderIndexes(type, results, seen);
    }
  }

  return panelHtml;
}

function displayDatabaseSettings() {
  let database = getCurrentDatabase();
  if (database == null || database == "") return;

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/query/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: "sql",
        command: "select expand( settings ) from schema:database",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      if ($.fn.dataTable.isDataTable("#dbSettings"))
        try {
          $("#dbSettings").DataTable().destroy();
          $("#serverMetrics").empty();
        } catch (e) {}

      var tableRecords = [];

      for (let i in data.result) {
        let row = data.result[i];

        let record = [];
        record.push(row.key);
        record.push(row.value);
        record.push(row.description);
        record.push(row.default);
        record.push(row.overridden);
        tableRecords.push(record);
      }

      $("#dbSettings").DataTable({
        paging: false,
        ordering: false,
        autoWidth: false,
        columns: [
          { title: "Key", width: "25%", render: renderEscaped },
          {
            title: "Value",
            width: "20%",
            render: function (data, type, row) {
              return "<a href='#'" + studioAction("updateDatabaseSetting", [String(row[0]), String(row[1])]) + " class='studio-text-success'><b>" + escapeHtml(data) + "</b></a>";
            },
          },
          { title: "Description", width: "33%", render: renderEscaped },
          { title: "Default", width: "15%", render: renderEscaped },
          { title: "Overridden", width: "7%", render: renderEscaped },
        ],
        data: tableRecords,
      });
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    })
    .always(function (data) {
      $("#executeSpinner").hide();
    });
}

function updateDatabaseSetting(key, value) {
  let html = "<b>" + escapeHtml(key) + "</b> = <input class='form-control mt-2' id='updateSettingInput' value='" + escapeHtml(value) + "' " +
    "data-enter-click='globalModalConfirmBtn'>";
  html += "<br><p><i>The setting will be saved in the database configuration.</i></p>";

  globalPrompt("Update Database Setting", html, "Update", function() {
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/server",
        data: JSON.stringify({
          command: "set database setting " + getCurrentDatabase() + " " + key + " " + $("#updateSettingInput").val(),
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        displayDatabaseSettings();
      })
      .fail(function (jqXHR) {
        globalNotifyError(jqXHR.responseText);
      });
  });
}

// Database backup functionality
var dbBackupsLoaded = false;

function loadDatabaseBackups() {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "No database selected", "danger");
    return;
  }

  // Reset loaded flag when explicitly refreshing
  dbBackupsLoaded = true;

  // Load backup config first
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/server",
      data: JSON.stringify({ command: "get backup config" }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      if (data.config == null || data.config === "null") {
        $("#dbBackupConfigInfo").html(
          '<p class="text-warning">Auto-backup is not configured. Go to Server &gt; Backup tab to configure it.</p>'
        );
      } else {
        displayDbBackupConfig(data.config, data.enabled, data.message);
      }
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      $("#dbBackupConfigInfo").html('<p class="text-danger">Error loading configuration</p>');
    });

  // Load backup list
  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/server",
      data: JSON.stringify({ command: "list backups " + database }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      displayDbBackupList(data);
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      globalNotifyError(jqXHR.responseText);
    });
}

function displayDbBackupConfig(config, pluginEnabled, message) {
  let html = "";

  if (!pluginEnabled && message) {
    html += '<div class="alert alert-warning mb-2"><i class="fa fa-exclamation-triangle"></i> ' + escapeHtml(message) + "</div>";
  } else if (!pluginEnabled) {
    html += '<div class="alert alert-info mb-2"><i class="fa fa-info-circle"></i> Configuration saved. Restart server to enable auto-backup.</div>';
  }

  html += "<table class='table table-sm'>";
  html += "<tr><td><strong>Enabled</strong></td><td>" + (config.enabled ? "Yes" : "No") + "</td></tr>";
  html += "<tr><td><strong>Backup Directory</strong></td><td>" + escapeHtml(config.backupDirectory || "./backups") + "</td></tr>";

  if (config.defaults) {
    let defaults = config.defaults;
    html += "<tr><td><strong>Run On Server</strong></td><td>" + escapeHtml(defaults.runOnServer || "$leader") + "</td></tr>";

    if (defaults.schedule) {
      let sched = defaults.schedule;
      if (sched.type === "frequency") {
        html += "<tr><td><strong>Schedule</strong></td><td>Every " + sched.frequencyMinutes + " minutes</td></tr>";
      } else if (sched.type === "cron") {
        html += "<tr><td><strong>Schedule</strong></td><td>CRON: " + escapeHtml(sched.expression || "") + "</td></tr>";
      }

      if (sched.timeWindow) {
        html +=
          "<tr><td><strong>Time Window</strong></td><td>" +
          escapeHtml(sched.timeWindow.start || "") +
          " - " +
          escapeHtml(sched.timeWindow.end || "") +
          "</td></tr>";
      }
    }

    if (defaults.retention) {
      let ret = defaults.retention;
      html += "<tr><td><strong>Max Files</strong></td><td>" + ret.maxFiles + "</td></tr>";
      if (ret.tiered) {
        html +=
          "<tr><td><strong>Tiered Retention</strong></td><td>Hourly: " +
          ret.tiered.hourly +
          ", Daily: " +
          ret.tiered.daily +
          ", Weekly: " +
          ret.tiered.weekly +
          ", Monthly: " +
          ret.tiered.monthly +
          ", Yearly: " +
          ret.tiered.yearly +
          "</td></tr>";
      }
    }
  }

  html += "</table>";
  $("#dbBackupConfigInfo").html(html);
}

function displayDbBackupList(data) {
  // Update statistics
  $("#dbBackupTotalCount").text(data.totalCount || data.backups.length);
  $("#dbBackupTotalSize").text(globalFormatSpace(data.totalSize || 0));

  // Setup DataTable
  if ($.fn.dataTable.isDataTable("#dbBackupList")) {
    try {
      $("#dbBackupList").DataTable().destroy();
      $("#dbBackupList").empty();
    } catch (e) {}
  }

  let tableRecords = [];

  for (let i in data.backups) {
    let backup = data.backups[i];

    let fileName = backup.fileName || "";
    let actions =
      "<button class='btn btn-sm btn-outline-primary me-1' title='Restore this backup'" + studioAction("restoreBackupAction", [fileName]) + "><i class='fa fa-rotate-left'></i> Restore</button>" +
      "<button class='btn btn-sm btn-outline-danger' title='Delete this backup'" + studioAction("deleteBackupAction", [fileName]) + "><i class='fa fa-trash'></i> Delete</button>";

    let record = [];
    record.push(escapeHtml(backup.fileName));
    record.push(backup.timestamp ? formatBackupTimestamp(backup.timestamp) : "-");
    record.push(globalFormatSpace(backup.size));
    record.push(actions);
    tableRecords.push(record);
  }

  $("#dbBackupList").DataTable({
    paging: true,
    ordering: true,
    order: [[1, "desc"]],
    pageLength: 25,
    columns: [
      { title: "File Name", width: "45%" },
      { title: "Timestamp", width: "25%" },
      { title: "Size", width: "12%" },
      { title: "Actions", width: "18%", orderable: false, className: "text-nowrap" },
    ],
    data: tableRecords,
  });
}

function formatBackupTimestamp(timestamp) {
  if (!timestamp) return "-";
  try {
    let date = new Date(timestamp);
    return (
      date.toLocaleDateString() +
      " " +
      date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" })
    );
  } catch (e) {
    return timestamp;
  }
}

function triggerDatabaseBackup() {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "No database selected", "danger");
    return;
  }

  globalConfirm(
    "Trigger Backup",
    "Are you sure you want to trigger an immediate backup for database '" + escapeHtml(database) + "'?",
    "info",
    function () {
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/server",
          data: JSON.stringify({ command: "trigger backup " + database }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          let msg = "Backup completed successfully for database '" + database + "'";
          if (data.backupFile) {
            msg += " (file: " + data.backupFile + ")";
          }
          globalNotify("Backup", msg, "success");
          // Reload the backup list to show the new backup
          loadDatabaseBackups();
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    }
  );
}

// Restore a single backup file. Prompts for the target database name (defaulting to the source
// database). If the chosen name matches an existing database, an explicit overwrite confirmation is
// required; otherwise the backup is restored into a brand new database.
function restoreBackupAction(fileName) {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "No database selected", "danger");
    return;
  }

  globalPrompt(
    "Restore Backup",
    "<p>Restore backup <strong>" + escapeHtml(fileName) + "</strong> into the database:</p>" +
      "<input type='text' class='form-control' id='restoreTargetDb' value='" + escapeHtml(database) + "' />" +
      "<small class='text-muted'>If the database already exists you will be asked to confirm overwriting it.</small>",
    "Restore",
    function (values) {
      let target = (values.restoreTargetDb || "").trim();
      if (target == "") {
        globalNotify("Error", "Target database name is required", "danger");
        return;
      }

      let exists = typeof globalDatabaseList !== "undefined" && globalDatabaseList.indexOf(target) !== -1;
      if (exists) {
        globalConfirm(
          "Overwrite Database",
          "Database '" + escapeHtml(target) + "' already exists.<br>Restoring will <strong>permanently replace</strong> it with the backup content. Any data created after the backup will be lost.<br><br>Are you sure?",
          "warning",
          function () {
            doRestoreBackup(database, fileName, target, true);
          }
        );
      } else {
        doRestoreBackup(database, fileName, target, false);
      }
    }
  );
}

function doRestoreBackup(sourceDatabase, fileName, target, overwrite) {
  let command = "restore backup " + sourceDatabase + " " + fileName + " as " + target;

  globalNotify("Restore", "Restoring backup into '" + target + "'...", "info");

  let onComplete = function () {
    globalNotify("Restore", "Backup restored successfully into '" + target + "'", "success");
    updateDatabases(null, target);
  };
  let onError = function (msg) {
    globalNotifyError(msg || "Restore failed");
  };

  importWithSSE(command, onComplete, onError, { overwrite: overwrite });
}

// Permanently delete a single backup file.
function deleteBackupAction(fileName) {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    globalNotify("Error", "No database selected", "danger");
    return;
  }

  globalConfirm(
    "Delete Backup",
    "Are you sure you want to permanently delete backup '" + escapeHtml(fileName) + "'?",
    "warning",
    function () {
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/server",
          data: JSON.stringify({ command: "delete backup " + database + " " + fileName }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function () {
          globalNotify("Delete Backup", "Backup '" + fileName + "' deleted", "success");
          loadDatabaseBackups();
        })
        .fail(function (jqXHR) {
          globalNotifyError(jqXHR.responseText);
        });
    }
  );
}

// Register tab change handler for database sub-tabs
$(document).ready(function () {
  $('a[data-toggle="tab"]').on("shown.bs.tab", function (e) {
    var activeTab = this.id;
    if (activeTab == "tab-db-backup-sel") {
      if (!dbBackupsLoaded)
        loadDatabaseBackups();
    } else if (activeTab == "tab-db-timeseries-sel") {
      initTimeSeries();
    } else if (activeTab == "tab-db-metrics-sel") {
      loadDatabaseMetrics();
    } else if (activeTab == "tab-db-buckets-sel") {
      loadStorageBuckets();
    } else if (activeTab == "tab-db-indexes-sel") {
      loadStorageIndexes();
    } else if (activeTab == "tab-db-dictionary-sel") {
      loadStorageDictionary();
    } else if (activeTab == "tab-db-links-sel") {
      loadDatabaseLinks();
    }
  });

  $(document).on("databaseChanged", function () {
    if ($("#tab-db-links-sel").hasClass("active"))
      loadDatabaseLinks();
  });

  $("#dbMetricsAutoRefresh").on("change", function () {
    if (this.checked)
      startDbMetricsAutoRefresh();
    else
      stopDbMetricsAutoRefresh();
  });
});

// ===== Materialized Views =====

var _mvAutoRefreshInterval = null;

// Issue #7124: the BUILDING poller writes into #dbTypeDetail, so every function that takes that pane over has to
// cancel it first - otherwise the old view's status keeps overwriting the type the user has just selected. Same
// shape as stopDbMetricsAutoRefresh(): clearing the handle as well is what makes a second call a no-op.
function stopMaterializedViewAutoRefresh() {
  if (_mvAutoRefreshInterval) {
    clearInterval(_mvAutoRefreshInterval);
    _mvAutoRefreshInterval = null;
  }
}

function fetchMaterializedViews(callback) {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    if (callback) callback([]);
    return;
  }

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/query/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: "sql",
        command: "select from schema:materializedViews",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      window._schemaMaterializedViews = data.result || [];
      if (callback) callback(data.result || []);
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      window._schemaMaterializedViews = [];
      if (callback) callback([]);
    });
}

function renderMaterializedViewsSidebarSection(views, isQuerySidebar) {
  let html = "";
  let palette = sidebarBadgeColors.materializedView;

  html += "<div class='sidebar-section'>";
  html += "<div class='sidebar-section-header'><i class='fa fa-layer-group'></i> Materialized Views <span class='sidebar-count'>(" + views.length + ")</span>";
  if (!isQuerySidebar)
    html += "<span class='sidebar-section-header-actions'><button" + studioAction("createMaterializedView") + " data-prevent-default title='Create materialized view'><i class='fa fa-plus'></i></button></span>";
  html += "</div>";
  html += "<div class='sidebar-badges'>";

  for (let j = 0; j < views.length; j++) {
    let view = views[j];
    let color = palette[j % palette.length];
    let name = escapeHtml(view.name);
    let statusClass = "mv-status-dot-" + (view.status || "valid").toLowerCase();

    html += "<a class='sidebar-badge' href='#' style='background-color: " + color + "'";
    html += schemaActionAttrs(isQuerySidebar ? "browse-records" : "show-materialized-view-detail", view.name);
    html += " title='" + name + " (Materialized View)'>";
    html += "<span class='mv-status-dot " + statusClass + "'></span>";
    html += "<span class='sidebar-badge-name'>" + name + "</span>";
    html += "</a>";
  }

  html += "</div></div>";
  return html;
}

/**
 * Renders MV badges without the section wrapper (for use inside the OLAP section).
 */
function renderMaterializedViewsSidebarBadges(views, isQuerySidebar) {
  let html = "";
  let count = (views && views.length) || 0;
  let palette = sidebarBadgeColors.materializedView;

  html += "<div class='sidebar-subsection-header'><i class='fa fa-layer-group'></i> Materialized Views <span class='sidebar-count'>(" + count + ")</span>";
  if (!isQuerySidebar)
    html += "<span class='sidebar-section-header-actions'><button" + studioAction("createMaterializedView") + " data-prevent-default title='Create materialized view'><i class='fa fa-plus'></i></button></span>";
  html += "</div>";

  if (count === 0) return html;

  html += "<div class='sidebar-badges'>";

  for (let j = 0; j < views.length; j++) {
    let view = views[j];
    let color = palette[j % palette.length];
    let name = escapeHtml(view.name);
    let statusClass = "mv-status-dot-" + (view.status || "valid").toLowerCase();

    html += "<a class='sidebar-badge' href='#' style='background-color: " + color + "'";
    html += schemaActionAttrs(isQuerySidebar ? "browse-records" : "show-materialized-view-detail", view.name);
    html += " title='" + name + " (Materialized View)'>";
    html += "<span class='mv-status-dot " + statusClass + "'></span>";
    html += "<span class='sidebar-badge-name'>" + name + "</span>";
    html += "</a>";
  }

  html += "</div>";
  return html;
}

// ===== Graph Analytical Views =====

function fetchGraphAnalyticalViews(callback) {
  let database = getCurrentDatabase();
  if (database == null || database == "") {
    if (callback) callback([]);
    return;
  }

  jQuery
    .ajax({
      type: "POST",
      url: "api/v1/query/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: "sql",
        command: "select from schema:graphAnalyticalViews",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function (data) {
      window._schemaGraphAnalyticalViews = data.result || [];
      if (callback) callback(data.result || []);
    })
    .fail(function (jqXHR, textStatus, errorThrown) {
      window._schemaGraphAnalyticalViews = [];
      if (callback) callback([]);
    });
}

function renderGavSidebarBadges(gavs, isQuerySidebar) {
  let html = "";
  let count = (gavs && gavs.length) || 0;
  let palette = ["#0ea5e9", "#0284c7", "#0369a1", "#38bdf8", "#7dd3fc", "#0c4a6e"];

  html += "<div class='sidebar-subsection-header'><i class='fa fa-project-diagram'></i> Graph Analytical Views <span class='sidebar-count'>(" + count + ")</span>";
  if (!isQuerySidebar)
    html += "<span class='sidebar-section-header-actions'><button" + studioAction("createGraphAnalyticalView") + " data-prevent-default title='Create graph analytical view'><i class='fa fa-plus'></i></button></span>";
  html += "</div>";

  if (count === 0) return html;

  html += "<div class='sidebar-badges'>";

  for (let j = 0; j < gavs.length; j++) {
    let gav = gavs[j];
    let color = palette[j % palette.length];
    let name = escapeHtml(gav.name);
    let statusClass = mvStatusDotClass(gav.status);

    html += "<a class='sidebar-badge' href='#' style='background-color: " + color + "'";
    if (!isQuerySidebar)
      html += schemaActionAttrs("show-gav-detail", gav.name);
    html += " title='" + name + " (Graph Analytical View)'>";
    html += "<span class='mv-status-dot " + statusClass + "'></span>";
    html += "<span class='sidebar-badge-name'>" + name + "</span>";
    html += "</a>";
  }

  html += "</div>";
  return html;
}

function showGavDetail(gavName) {
  // The detail pane is about to belong to this view: stop a materialized view still polling into it (issue #7124).
  stopMaterializedViewAutoRefresh();

  let gavs = window._schemaGraphAnalyticalViews;
  if (!gavs) return;

  let gav = null;
  for (let i = 0; i < gavs.length; i++) {
    if (gavs[i].name === gavName) {
      gav = gavs[i];
      break;
    }
  }
  if (!gav) return;

  let html = "<div class='mv-detail-panel'>";
  html += "<h5><i class='fa fa-project-diagram'></i> " + escapeHtml(gav.name) + "</h5>";

  // Status badge
  let statusClass = mvStatusBadgeClass(gav.status);
  html += "<p><span class='mv-status-badge " + statusClass + "'>" + escapeHtml(gav.status || "UNKNOWN") + "</span></p>";
  // Why the last build failed: the view holds nothing (FAILED) or serves its previous snapshot (STALE)
  if (gav.buildError)
    html += "<div class='mv-info-row text-danger'><span class='mv-info-label'>Build Error:</span> " + escapeHtml(gav.buildError) + "</div>";

  // Configuration info
  html += "<div class='mv-info-row'><span class='mv-info-label'>Vertex Types:</span> ";
  if (gav.vertexTypes && gav.vertexTypes.length > 0)
    html += escapeHtml(gav.vertexTypes.join(", "));
  else
    html += "<em>All types</em>";
  html += "</div>";

  html += "<div class='mv-info-row'><span class='mv-info-label'>Edge Types:</span> ";
  if (gav.edgeTypes && gav.edgeTypes.length > 0)
    html += escapeHtml(gav.edgeTypes.join(", "));
  else
    html += "<em>All types</em>";
  html += "</div>";

  if (gav.propertyFilter && gav.propertyFilter.length > 0)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Properties:</span> " + escapeHtml(gav.propertyFilter.join(", ")) + "</div>";

  if (gav.edgePropertyFilter && gav.edgePropertyFilter.length > 0)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Edge Properties:</span> " + escapeHtml(gav.edgePropertyFilter.join(", ")) + "</div>";

  let currentMode = escapeHtml(gav.updateMode || "OFF");
  html += "<div class='mv-info-row'><span class='mv-info-label'>Update Mode:</span> ";
  html += "<select class='form-select form-select-sm d-inline-block' style='width:auto;' id='gavUpdateModeSelect'" + schemaActionAttrs("alter-gav-update-mode", gav.name) + ">";
  let modes = ["OFF", "SYNCHRONOUS", "ASYNCHRONOUS"];
  for (let m = 0; m < modes.length; m++)
    html += "<option value='" + modes[m] + "'" + (modes[m] === currentMode ? " selected" : "") + ">" + modes[m] + "</option>";
  html += "</select>";
  html += "</div>";

  html += "<div class='mv-info-row'><span class='mv-info-label'>Compaction:</span> " + (gav.compactionThreshold || 10000).toLocaleString() + "</div>";

  if (gav.nodeCount !== undefined)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Nodes:</span> " + (gav.nodeCount || 0).toLocaleString() + "</div>";
  if (gav.edgeCount !== undefined)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Edges:</span> " + (gav.edgeCount || 0).toLocaleString() + "</div>";
  if (gav.memoryUsageBytes !== undefined)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Memory:</span> " + formatBytes(gav.memoryUsageBytes) + "</div>";
  if (gav.buildDurationMs !== undefined && gav.buildDurationMs > 0)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Last Build Time:</span> " + formatDuration(gav.buildDurationMs) + "</div>";

  if (gav.contractionHierarchies && gav.contractionHierarchies.length > 0) {
    for (let h = 0; h < gav.contractionHierarchies.length; h++) {
      let cch = gav.contractionHierarchies[h];
      html += "<div class='mv-info-row'><span class='mv-info-label'>CCH (" + escapeHtml(cch.weightProperty) + "):</span> ";
      html += escapeHtml(cch.status || "");
      if (cch.arcs !== undefined)
        html += ", " + (cch.arcs || 0).toLocaleString() + " arcs";
      if (cch.memoryUsageBytes !== undefined)
        html += ", " + formatBytes(cch.memoryUsageBytes);
      if (cch.statusReason)
        html += "<br><small class='text-muted'>" + escapeHtml(cch.statusReason) + "</small>";
      html += "</div>";
    }
  }

  // Actions
  html += "<div class='mt-3 d-flex gap-2'>";
  html += "<button class='btn btn-sm btn-outline-primary'" + schemaActionAttrs("rebuild-gav", gav.name) + "><i class='fa fa-sync'></i> Rebuild</button>";
  html += "<button class='btn btn-sm btn-outline-danger'" + schemaActionAttrs("drop-gav", gav.name) + "><i class='fa fa-trash'></i> Drop</button>";
  html += "</div>";

  html += "</div>";
  $("#dbTypeDetail").html(html);
}

function createGraphAnalyticalView() {
  // Collect vertex and edge types from the schema with record counts
  let vertexTypes = [];
  let edgeTypes = [];
  let typeCounts = {}; // name -> count
  let typeProperties = {}; // name -> number of properties
  let typePropertyNames = {}; // name -> array of property names
  if (window._schemaTypes) {
    for (let i in window._schemaTypes) {
      let t = window._schemaTypes[i];
      typeCounts[t.name] = t.records || 0;
      typeProperties[t.name] = (t.properties && t.properties.length) || 0;
      typePropertyNames[t.name] = t.properties ? t.properties.map(function (p) { return p.name; }) : [];
      if (t.type === "vertex")
        vertexTypes.push(t.name);
      else if (t.type === "edge")
        edgeTypes.push(t.name);
    }
    vertexTypes.sort(function (a, b) { return a.localeCompare(b); });
    edgeTypes.sort(function (a, b) { return a.localeCompare(b); });
  }

  // Store for RAM estimation
  window._gavCreateTypeCounts = typeCounts;
  window._gavCreateTypeProperties = typeProperties;
  window._gavCreateTypePropertyNames = typePropertyNames;
  window._gavCreateVertexTypes = vertexTypes;
  window._gavCreateEdgeTypes = edgeTypes;

  let html = "";

  // -- RAM estimation bar (top, always visible) --
  html += "<div id='gavRamEstimate' class='gav-ram-panel'>";
  html += "<div class='gav-ram-header'><i class='fa fa-memory'></i> Estimated RAM Usage</div>";
  html += "<div class='gav-ram-bar-container'><div class='gav-ram-bar' id='gavRamBar' style='width:0%'></div></div>";
  html += "<div class='gav-ram-value' id='gavRamValue'>Calculating...</div>";
  html += "<div class='gav-ram-breakdown' id='gavRamBreakdown'></div>";
  html += "</div>";

  // -- View name --
  html += "<label for='inputGavName'>View name <span style='color:#dc3545'>*</span></label>";
  html += "<input class='form-control mt-1' id='inputGavName' placeholder='e.g. socialGraph'>";
  html += "<div id='gavNameFeedback' style='font-size:0.78rem;min-height:20px;margin-bottom:8px;'></div>";

  // -- Vertex types multi-select --
  html += "<label>Vertex Types</label>";
  html += "<select class='form-select mt-1 mb-2' id='inputGavVertexTypes' multiple style='height:auto;min-height:38px;max-height:120px;'>";
  html += "<option value='__ALL__' selected style='font-style:italic;'>All types</option>";
  for (let i = 0; i < vertexTypes.length; i++) {
    let cnt = typeCounts[vertexTypes[i]] || 0;
    html += "<option value='" + escapeHtml(vertexTypes[i]) + "'>" + escapeHtml(vertexTypes[i]) + " (" + cnt.toLocaleString() + ")</option>";
  }
  html += "</select>";
  if (vertexTypes.length === 0)
    html += "<small class='text-muted' style='display:block;margin-top:-4px;margin-bottom:10px;'>No vertex types defined yet.</small>";

  // -- Edge types multi-select --
  html += "<label>Edge Types</label>";
  html += "<select class='form-select mt-1 mb-2' id='inputGavEdgeTypes' multiple style='height:auto;min-height:38px;max-height:120px;'>";
  html += "<option value='__ALL__' selected style='font-style:italic;'>All types</option>";
  for (let i = 0; i < edgeTypes.length; i++) {
    let cnt = typeCounts[edgeTypes[i]] || 0;
    html += "<option value='" + escapeHtml(edgeTypes[i]) + "'>" + escapeHtml(edgeTypes[i]) + " (" + cnt.toLocaleString() + ")</option>";
  }
  html += "</select>";
  if (edgeTypes.length === 0)
    html += "<small class='text-muted' style='display:block;margin-top:-4px;margin-bottom:10px;'>No edge types defined yet.</small>";

  // -- Vertex Properties filter --
  html += "<label for='inputGavProperties'>Vertex Properties <small class='text-muted'>(optional, comma-separated)</small></label>";
  html += "<input class='form-control mt-1 mb-1' id='inputGavProperties' placeholder='e.g. name, age, score  or  !Body, !Text'>";
  html += "<small class='text-muted' style='display:block;margin-bottom:10px;'>Materialized in columnar storage. Leave empty for all. Prefix with <code>!</code> to exclude (e.g. <code>!Body, !Text</code> = all except Body and Text).</small>";

  // -- Edge Properties (new) --
  html += "<div class='gav-section-header'><label for='inputGavEdgeProperties'>Edge Properties</label>";
  html += " <span class='gav-info-toggle' id='gavEdgePropToggle' title='Show details'><i class='fa fa-circle-info'></i></span></div>";
  html += "<input class='form-control mt-1 mb-1' id='inputGavEdgeProperties' placeholder='e.g. weight, distance'>";
  html += "<small class='text-muted' style='display:block;margin-bottom:6px;'>Stored alongside CSR for weighted algorithms. Leave empty for none (default).</small>";
  html += "<div id='gavEdgePropInfo' class='gav-info-box' style='display:none;'>";
  html += "<b>When to use:</b> Enable edge properties when algorithms need edge weights (e.g., Dijkstra SSSP, weighted PageRank).<br>";
  html += "<b>Pros:</b> Zero OLTP access for weighted algorithms, columnar storage aligned with CSR for cache-friendly access.<br>";
  html += "<b>Cons:</b> Increases RAM by ~8 bytes per edge per numeric property. For large graphs with many edge properties, this can be significant.<br>";
  html += "<b>Recommendation:</b> Only include properties you actually need for graph algorithms. Leave empty if using only unweighted algorithms (BFS, PageRank, WCC, LCC, Label Propagation).";
  html += "</div>";

  // -- Contraction hierarchies --
  html += "<label for='inputGavCch' class='mt-2'>Shortest-Path Hierarchy (CCH) <small class='text-muted'>(optional, comma-separated weights)</small></label>";
  html += "<input class='form-control mt-1 mb-1' id='inputGavCch' placeholder='e.g. distance, travelTime'>";
  html += "<small class='text-muted' style='display:block;margin-bottom:10px;'>Keeps a Customizable Contraction Hierarchy per weight for fast point-to-point shortest paths (<code>algo.cch.shortestPath</code>, <code>cchShortestPath()</code>). Best on road, logistics and utility networks; refused on graphs without small separators. Weights are added to the edge properties.</small>";

  // -- Update mode --
  html += "<label for='inputGavUpdateMode' class='mt-2'>Update Mode</label>";
  html += "<select class='form-select mt-1 mb-1' id='inputGavUpdateMode'>";
  html += "<option value='OFF'>OFF — manual rebuild only</option>";
  html += "<option value='SYNCHRONOUS' selected>SYNCHRONOUS — overlay on commit (no stale window)</option>";
  html += "<option value='ASYNCHRONOUS'>ASYNCHRONOUS — async rebuild on commit</option>";
  html += "</select>";
  html += "<small class='text-muted' style='display:block;margin-bottom:10px;' id='gavUpdateModeHelp'>Changes are applied as an overlay on each commit. No stale window, but slightly more RAM for the overlay buffer.</small>";

  // -- Advanced settings (collapsed) --
  html += "<div class='gav-advanced-toggle' id='gavAdvancedToggle'><i class='fa fa-chevron-right'></i> Advanced Settings</div>";
  html += "<div id='gavAdvancedPanel' style='display:none;'>";

  // Compaction threshold
  html += "<label for='inputGavCompactionThreshold'>Compaction Threshold <small class='text-muted'>(default 10,000)</small></label>";
  html += "<input class='form-control mt-1 mb-1' id='inputGavCompactionThreshold' type='number' min='0' placeholder='10000'>";
  html += "<small class='text-muted' style='display:block;margin-bottom:10px;'>Number of delta edges before triggering a full CSR rebuild. Only used with SYNCHRONOUS mode. Set to 0 to disable.</small>";

  // If not exists
  html += "<div class='form-check mt-2'>";
  html += "<input class='form-check-input' type='checkbox' id='inputGavIfNotExists'>";
  html += "<label class='form-check-label' for='inputGavIfNotExists'>If not exists (skip if view already exists)</label>";
  html += "</div>";

  html += "</div>"; // end advanced panel

  globalPrompt("Create Graph Analytical View", html, "Create", function () {
    let name = $("#inputGavName").val().trim();
    if (!name) {
      globalNotify("Error", "View name is required", "danger");
      return;
    }

    let command = "CREATE GRAPH ANALYTICAL VIEW";
    if ($("#inputGavIfNotExists").prop("checked"))
      command += " IF NOT EXISTS";
    command += " " + quoteSqlName(name);

    let vt = $("#inputGavVertexTypes").val();
    // Filter out the "All types" sentinel — no VERTEX TYPES clause means all
    if (vt)
      vt = vt.filter(function (v) { return v !== "__ALL__"; });
    if (vt && vt.length > 0)
      command += " VERTEX TYPES (" + vt.map(function (v) { return quoteSqlName(v); }).join(", ") + ")";

    let et = $("#inputGavEdgeTypes").val();
    if (et)
      et = et.filter(function (e) { return e !== "__ALL__"; });
    if (et && et.length > 0)
      command += " EDGE TYPES (" + et.map(function (e) { return quoteSqlName(e); }).join(", ") + ")";

    let props = $("#inputGavProperties").val().trim();
    if (props) {
      let propList = props.split(",").filter(function (p) { return p.trim() !== ""; }).map(function (p) { return quoteSqlName(p.trim()); });
      if (propList.length > 0)
        command += " PROPERTIES (" + propList.join(", ") + ")";
    }

    let edgeProps = $("#inputGavEdgeProperties").val().trim();
    if (edgeProps) {
      let edgePropList = edgeProps.split(",").filter(function (p) { return p.trim() !== ""; }).map(function (p) { return quoteSqlName(p.trim()); });
      if (edgePropList.length > 0)
        command += " EDGE PROPERTIES (" + edgePropList.join(", ") + ")";
    }

    let updateMode = $("#inputGavUpdateMode").val();
    if (updateMode && updateMode !== "OFF")
      command += " UPDATE MODE " + updateMode;

    let compThreshold = $("#inputGavCompactionThreshold").val();
    if (compThreshold && parseInt(compThreshold) > 0)
      command += " COMPACTION THRESHOLD " + parseInt(compThreshold);

    command += buildGavCchClause($("#inputGavCch").val());

    let database = getCurrentDatabase();
    if (database === "") {
      globalNotify("Error", "Database not selected", "danger");
      return;
    }

    jQuery.ajax({
      type: "POST",
      url: "api/v1/command/" + encodeDatabaseName(database),
      data: JSON.stringify({
        language: "sql",
        command: command,
        serializer: "record",
      }),
      beforeSend: function (xhr) {
        xhr.setRequestHeader("Authorization", globalCredentials);
      },
    })
    .done(function () {
      globalNotify("Success", "Graph Analytical View '" + name + "' created.", "success");
      displaySchema();
    })
    .fail(function (jqXHR) {
      globalNotifyError(jqXHR.responseText);
    });
  });

  // Wire up interactive behaviors after the modal renders
  setTimeout(function () {
    // Name validation
    $("#inputGavName").on("input", function () {
      let name = $(this).val().trim();
      let feedback = $("#gavNameFeedback");
      if (name === "") {
        feedback.html("");
        $(this).removeClass("is-invalid is-valid");
        return;
      }
      if (/[^a-zA-Z0-9_]/.test(name)) {
        feedback.html("<span style='color:#dc3545;'><i class='fa fa-circle-exclamation'></i> Only letters, digits and underscores allowed</span>");
        $(this).addClass("is-invalid").removeClass("is-valid");
      } else {
        feedback.html("<span style='color:#198754;'><i class='fa fa-circle-check'></i> Valid</span>");
        $(this).addClass("is-valid").removeClass("is-invalid");
      }
    });

    // Update mode help text
    $("#inputGavUpdateMode").on("change", function () {
      let mode = $(this).val();
      let helpTexts = {
        "OFF": "The view must be rebuilt manually after data changes.",
        "SYNCHRONOUS": "Changes are applied as an overlay on each commit. No stale window, but slightly more RAM for the overlay buffer.",
        "ASYNCHRONOUS": "A full rebuild is triggered asynchronously after each commit. Brief BUILDING window during rebuild."
      };
      $("#gavUpdateModeHelp").text(helpTexts[mode] || "");
      gavUpdateRamEstimate();
    });

    // Edge property info toggle
    $("#gavEdgePropToggle").on("click", function () {
      $("#gavEdgePropInfo").slideToggle(150);
    });

    // Advanced settings toggle
    $("#gavAdvancedToggle").on("click", function () {
      let panel = $("#gavAdvancedPanel");
      let icon = $(this).find("i");
      panel.slideToggle(150);
      icon.toggleClass("fa-chevron-right fa-chevron-down");
    });

    // "All types" mutual exclusion: selecting specific types deselects "All types" and vice versa
    $("#inputGavVertexTypes, #inputGavEdgeTypes").on("change", function () {
      let sel = $(this);
      let vals = sel.val() || [];
      if (vals.includes("__ALL__") && vals.length > 1) {
        // User clicked "All types" while specific types were selected -> select only "All types"
        // OR user clicked a specific type while "All types" was selected -> deselect "All types"
        let allWasSelected = sel.data("prevHadAll");
        if (allWasSelected)
          sel.val(vals.filter(function (v) { return v !== "__ALL__"; }));
        else
          sel.val(["__ALL__"]);
      }
      sel.data("prevHadAll", (sel.val() || []).includes("__ALL__"));
    });
    // Initialize prevHadAll
    $("#inputGavVertexTypes").data("prevHadAll", true);
    $("#inputGavEdgeTypes").data("prevHadAll", true);

    // Live RAM estimation on any input change
    $("#inputGavVertexTypes, #inputGavEdgeTypes").on("change", gavUpdateRamEstimate);
    $("#inputGavProperties, #inputGavEdgeProperties").on("input", gavUpdateRamEstimate);
    $("#inputGavUpdateMode").on("change", gavUpdateRamEstimate);
    $("#inputGavCch").on("input", gavUpdateRamEstimate);

    // Initial estimate
    gavUpdateRamEstimate();
  }, 100);
}

/**
 * Estimates RAM usage for a GAV based on current form selections and updates the UI in real time.
 *
 * Estimation model (per CSR documentation):
 *   CSR topology:      ~8 bytes/node (offsets) + ~4 bytes/edge (neighbors), doubled for forward+backward
 *   Node ID mapping:   ~8 bytes/node
 *   Vertex properties:  ~8 bytes/node/property (columnar)
 *   Edge properties:    ~8 bytes/edge/property (columnar + null bitset)
 *   Overlay (SYNC):    ~10% overhead on base CSR
 */
function gavUpdateRamEstimate() {
  let typeCounts = window._gavCreateTypeCounts || {};
  let typeProperties = window._gavCreateTypeProperties || {};
  let typePropertyNames = window._gavCreateTypePropertyNames || {};
  let allVertexTypes = window._gavCreateVertexTypes || [];
  let allEdgeTypes = window._gavCreateEdgeTypes || [];

  // Selected types (empty or "All types" = all)
  let selectedVT = ($("#inputGavVertexTypes").val() || []).filter(function (v) { return v !== "__ALL__"; });
  let selectedET = ($("#inputGavEdgeTypes").val() || []).filter(function (v) { return v !== "__ALL__"; });
  let vtList = selectedVT.length > 0 ? selectedVT : allVertexTypes;
  let etList = selectedET.length > 0 ? selectedET : allEdgeTypes;

  // Count nodes and edges
  let totalNodes = 0;
  for (let i = 0; i < vtList.length; i++)
    totalNodes += typeCounts[vtList[i]] || 0;
  let totalEdges = 0;
  for (let i = 0; i < etList.length; i++)
    totalEdges += typeCounts[etList[i]] || 0;

  // Helper: count effective properties for a list of types given a user input string
  // Returns the max effective property count across all types in the list
  function countEffectiveProps(propInput, typeList) {
    if (!propInput) {
      // All properties — use max from schema
      let maxProps = 0;
      for (let i = 0; i < typeList.length; i++)
        maxProps = Math.max(maxProps, typeProperties[typeList[i]] || 0);
      return maxProps;
    }
    let propEntries = propInput.split(",").filter(function (p) { return p.trim() !== ""; });
    let hasExclusions = propEntries.some(function (p) { return p.trim().startsWith("!"); });
    if (hasExclusions) {
      // Exclusion mode: for each type, count schema properties that are NOT excluded
      let excludedNames = propEntries
        .filter(function (p) { return p.trim().startsWith("!"); })
        .map(function (p) { return p.trim().substring(1).trim().toLowerCase(); });
      let maxProps = 0;
      for (let i = 0; i < typeList.length; i++) {
        let names = typePropertyNames[typeList[i]] || [];
        let remaining = names.filter(function (n) {
          return excludedNames.indexOf(n.toLowerCase()) < 0;
        }).length;
        maxProps = Math.max(maxProps, remaining);
      }
      return maxProps;
    }
    return propEntries.length;
  }

  // Count properties
  let vertexPropInput = ($("#inputGavProperties").val() || "").trim();
  let numVertexProps = countEffectiveProps(vertexPropInput, vtList);

  let edgePropInput = ($("#inputGavEdgeProperties").val() || "").trim();
  let numEdgeProps = countEffectiveProps(edgePropInput, etList);

  let updateMode = $("#inputGavUpdateMode").val();

  // Calculate RAM components
  let csrBytes = totalNodes * 16 + totalEdges * 8;   // fwd+bwd offsets (2*4 bytes * N+1) + fwd+bwd neighbors (2*4 bytes * E)
  let mappingBytes = totalNodes * 8;                   // NodeIdMapping (~8 bytes/node)
  let vertexPropBytes = totalNodes * numVertexProps * 8; // columnar arrays
  let edgePropBytes = totalEdges * numEdgeProps * 9;   // 8 bytes data + ~1 byte null bitset per edge per property
  let overlayBytes = 0;
  if (updateMode === "SYNCHRONOUS")
    overlayBytes = Math.ceil((csrBytes + mappingBytes) * 0.1); // ~10% for overlay structures

  let cchWeights = parseGavCchWeights($("#inputGavCch").val());
  let cchBytes = gavCchEstimateBytes(totalEdges, cchWeights.length);

  let totalBytes = csrBytes + mappingBytes + vertexPropBytes + edgePropBytes + overlayBytes + cchBytes;

  // Update the UI
  let barEl = $("#gavRamBar");
  let valueEl = $("#gavRamValue");
  let breakdownEl = $("#gavRamBreakdown");

  if (totalNodes === 0 && totalEdges === 0) {
    valueEl.html("<span class='text-muted'>No data yet — create vertex and edge types with data first</span>");
    barEl.css("width", "0%");
    breakdownEl.html("");
    return;
  }

  valueEl.html("<b>" + formatBytes(totalBytes) + "</b> estimated");

  // Color the bar based on size
  let pct = Math.min(100, Math.max(3, totalBytes / (512 * 1024 * 1024) * 100)); // scale to 512MB
  let barColor = totalBytes < 50 * 1024 * 1024 ? "#22c55e" :
                 totalBytes < 200 * 1024 * 1024 ? "#eab308" :
                 totalBytes < 500 * 1024 * 1024 ? "#f97316" : "#ef4444";
  barEl.css({ "width": pct + "%", "background-color": barColor });

  // Breakdown
  let bd = "";
  bd += "<div class='gav-ram-row'><span>CSR topology (fwd + bwd)</span><span>" + formatBytes(csrBytes) + "</span></div>";
  bd += "<div class='gav-ram-row'><span>Node ID mapping</span><span>" + formatBytes(mappingBytes) + "</span></div>";
  if (vertexPropBytes > 0)
    bd += "<div class='gav-ram-row'><span>Vertex properties (" + numVertexProps + " col" + (numVertexProps > 1 ? "s" : "") + ")</span><span>" + formatBytes(vertexPropBytes) + "</span></div>";
  if (edgePropBytes > 0)
    bd += "<div class='gav-ram-row'><span>Edge properties (" + numEdgeProps + " col" + (numEdgeProps > 1 ? "s" : "") + ")</span><span>" + formatBytes(edgePropBytes) + "</span></div>";
  if (overlayBytes > 0)
    bd += "<div class='gav-ram-row'><span>Sync overlay buffer</span><span>~" + formatBytes(overlayBytes) + "</span></div>";
  if (cchBytes > 0)
    bd += "<div class='gav-ram-row'><span>Shortest-path hierarchies (" + cchWeights.length + ", road-like graph)</span><span>~" + formatBytes(cchBytes) + "</span></div>";
  bd += "<div class='gav-ram-row gav-ram-total'><span>Total (" + totalNodes.toLocaleString() + " nodes, " + totalEdges.toLocaleString() + " edges)</span><span>" + formatBytes(totalBytes) + "</span></div>";
  breakdownEl.html(bd);
}

function dropGav(gavName) {
  globalConfirm("Drop Graph Analytical View",
    "Are you sure you want to drop Graph Analytical View '" + escapeHtml(gavName) + "'?",
    "warning",
    function () {
      let database = getCurrentDatabase();
      jQuery.ajax({
        type: "POST",
        url: "api/v1/command/" + encodeDatabaseName(database),
        data: JSON.stringify({
          language: "sql",
          command: "DROP GRAPH ANALYTICAL VIEW " + quoteSqlName(gavName)
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function () {
        globalNotify("Success", "Graph Analytical View '" + gavName + "' dropped.", "success");
        $("#dbTypeDetail").html("");
        displaySchema();
      })
      .fail(function (jqXHR) {
        globalNotifyError(jqXHR.responseText);
      });
    }
  );
}

function alterGavUpdateMode(gavName, newMode) {
  let database = getCurrentDatabase();
  jQuery.ajax({
    type: "POST",
    url: "api/v1/command/" + encodeDatabaseName(database),
    data: JSON.stringify({
      language: "sql",
      command: "ALTER GRAPH ANALYTICAL VIEW " + quoteSqlName(gavName) + " UPDATE MODE " + newMode
    }),
    beforeSend: function (xhr) {
      xhr.setRequestHeader("Authorization", globalCredentials);
    },
  })
  .done(function () {
    globalNotify("Success", "Update mode changed to " + newMode, "success");
    displaySchema();
  })
  .fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

function rebuildGav(gavName) {
  let database = getCurrentDatabase();
  jQuery.ajax({
    type: "POST",
    url: "api/v1/command/" + encodeDatabaseName(database),
    data: JSON.stringify({
      language: "sql",
      command: "REBUILD GRAPH ANALYTICAL VIEW " + quoteSqlName(gavName)
    }),
    beforeSend: function (xhr) {
      xhr.setRequestHeader("Authorization", globalCredentials);
    },
  })
  .done(function () {
    globalNotify("Success", "Rebuild started for '" + gavName + "'", "success");
    displaySchema();
  })
  .fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

/**
 * The CCH clause of a CREATE GRAPH ANALYTICAL VIEW command for a comma-separated list of weight properties, or an empty
 * string when the list is empty. Each name is quoted like every other name the dialog writes.
 */
function buildGavCchClause(weights) {
  let names = parseGavCchWeights(weights);
  if (names.length === 0)
    return "";
  return " CCH (" + names.map(function (w) { return quoteSqlName(w); }).join(", ") + ")";
}

/** The weight property names of a comma-separated CCH input, trimmed, empty entries dropped. */
function parseGavCchWeights(weights) {
  if (!weights)
    return [];
  return String(weights).split(",").map(function (w) { return w.trim(); }).filter(function (w) { return w !== ""; });
}

/**
 * Estimated heap of the contraction hierarchies a view keeps: the supergraph is only known once built, so it assumes
 * the ~4 arcs per edge of a road-like graph, at ~52 bytes per arc (topology plus the directed metric).
 */
function gavCchEstimateBytes(edges, hierarchies) {
  return hierarchies > 0 ? edges * 4 * 52 * hierarchies : 0;
}

function formatBytes(bytes) {
  if (bytes === 0) return "0 B";
  let k = 1024;
  let sizes = ["B", "KB", "MB", "GB"];
  let i = Math.floor(Math.log(bytes) / Math.log(k));
  return parseFloat((bytes / Math.pow(k, i)).toFixed(1)) + " " + sizes[i];
}

function formatDuration(ms) {
  if (ms < 1000) return ms + " ms";
  if (ms < 60000) return (ms / 1000).toFixed(1) + " s";
  let minutes = Math.floor(ms / 60000);
  let seconds = ((ms % 60000) / 1000).toFixed(0);
  return minutes + " min " + seconds + " s";
}

function displayGavHealth(gavs) {
  let container = jQuery("#dbMetricsGavContainer");
  if (!gavs || gavs.length === 0) {
    container.html("<p class='text-muted'>No graph analytical views found.</p>");
    return;
  }

  let html = "<table class='table table-sm table-striped'>";
  html += "<thead><tr><th>Name</th><th>Status</th><th>Nodes</th><th>Edges</th><th>Memory</th><th>Update Mode</th></tr></thead>";
  html += "<tbody>";
  for (let i = 0; i < gavs.length; i++) {
    let g = gavs[i];
    let statusClass = mvStatusBadgeClass(g.status);
    html += "<tr>";
    html += "<td>" + escapeHtml(g.name) + "</td>";
    html += "<td><span class='mv-status-badge " + statusClass + "'>" + escapeHtml(g.status || "UNKNOWN") + "</span></td>";
    html += "<td>" + (g.nodeCount || "-").toLocaleString() + "</td>";
    html += "<td>" + (g.edgeCount || "-").toLocaleString() + "</td>";
    html += "<td>" + (g.memoryUsageBytes !== undefined ? formatBytes(g.memoryUsageBytes) : "-") + "</td>";
    html += "<td>" + escapeHtml(g.updateMode || "OFF") + "</td>";
    html += "</tr>";
  }
  html += "</tbody></table>";
  container.html(html);
}

function mvStatusDotClass(status) {
  let s = (status || "VALID").toUpperCase();
  if (s == "VALID" || s == "READY") return "mv-status-dot-valid";
  if (s == "BUILDING") return "mv-status-dot-building";
  if (s == "STALE") return "mv-status-dot-stale";
  // FAILED: a Graph Analytical View whose build threw and that has nothing to serve (issue #11011)
  if (s == "ERROR" || s == "FAILED") return "mv-status-dot-error";
  return "mv-status-dot-valid";
}

function mvStatusBadgeClass(status) {
  let s = (status || "VALID").toUpperCase();
  if (s == "VALID" || s == "READY") return "mv-status-badge-valid";
  if (s == "BUILDING") return "mv-status-badge-building";
  if (s == "STALE") return "mv-status-badge-stale";
  if (s == "ERROR" || s == "FAILED") return "mv-status-badge-error";
  return "mv-status-badge-valid";
}

function mvFormatRelativeTime(timestamp) {
  if (!timestamp || timestamp <= 0) return "Never";
  let diff = Date.now() - timestamp;
  if (diff < 0) diff = 0;
  let secs = Math.floor(diff / 1000);
  if (secs < 60) return secs + "s ago";
  let mins = Math.floor(secs / 60);
  if (mins < 60) return mins + "m ago";
  let hours = Math.floor(mins / 60);
  if (hours < 24) return hours + "h ago";
  let days = Math.floor(hours / 24);
  return days + "d ago";
}

function mvFormatInterval(ms) {
  if (!ms || ms <= 0) return "—";
  let secs = Math.floor(ms / 1000);
  if (secs < 60) return secs + " seconds";
  let mins = Math.floor(secs / 60);
  if (mins < 60) return mins + " minutes";
  let hours = Math.floor(mins / 60);
  return hours + " hours";
}

function showMaterializedViewDetail(viewName) {
  // Clear any existing auto-refresh
  stopMaterializedViewAutoRefresh();

  let views = window._schemaMaterializedViews;
  if (!views) return;

  let view = null;
  for (let i = 0; i < views.length; i++)
    if (views[i].name == viewName) { view = views[i]; break; }
  if (view == null) return;

  // Mark active badge
  $("#dbTypeBadges .sidebar-badge").removeClass("db-badge-active");
  $("#dbTypeBadges .sidebar-badge").each(function () {
    if ($(this).find(".sidebar-badge-name").text() == viewName)
      $(this).addClass("db-badge-active");
  });

  let status = (view.status || "VALID").toUpperCase();
  let statusBadgeClass = mvStatusBadgeClass(status);
  let statusDotClass = mvStatusDotClass(status);

  let html = "";

  // Header
  html += "<div class='d-flex align-items-center gap-3 mb-3'>";
  html += "<h4 style='margin:0;'>" + escapeHtml(view.name) + "</h4>";
  html += "<span class='db-type-category-badge' style='background-color:#a855f7;'>Materialized View</span>";
  html += "<span class='mv-status-badge " + statusBadgeClass + "'><span class='mv-status-dot " + statusDotClass + "'></span>" + escapeHtml(status) + "</span>";
  html += "</div>";

  // Defining Query
  html += "<div class='db-detail-section'>";
  html += "<h6><i class='fa fa-code'></i> Defining Query</h6>";
  html += "<div class='mv-query-block'>" + escapeHtml(view.query || "") + "</div>";
  html += "</div>";

  // Source Types
  if (view.sourceTypes && view.sourceTypes.length > 0) {
    html += "<div class='db-detail-section'>";
    html += "<h6><i class='fa fa-link'></i> Source Types</h6>";
    html += "<div class='d-flex flex-wrap gap-2'>";
    for (let i = 0; i < view.sourceTypes.length; i++) {
      html += "<span style='font-weight:600;'>" + renderTypeLink(view.sourceTypes[i]) + "</span>";
    }
    html += "</div></div>";
  }

  // Refresh Info
  html += "<div class='db-detail-section'>";
  html += "<h6><i class='fa fa-sync'></i> Refresh Info</h6>";
  html += "<div class='mv-info-row'><span class='mv-info-label'>Mode:</span> " + escapeHtml(view.refreshMode || "MANUAL") + "</div>";
  if ((view.refreshMode || "").toUpperCase() == "PERIODIC" && view.refreshInterval > 0)
    html += "<div class='mv-info-row'><span class='mv-info-label'>Interval:</span> " + escapeHtml(mvFormatInterval(view.refreshInterval)) + "</div>";
  html += "<div class='mv-info-row'><span class='mv-info-label'>Last Refresh:</span> " + escapeHtml(mvFormatRelativeTime(view.lastRefreshTime)) + "</div>";
  html += "<div class='mv-info-row'><span class='mv-info-label'>Status:</span> <span class='mv-status-badge " + statusBadgeClass + "'><span class='mv-status-dot " + statusDotClass + "'></span>" + escapeHtml(status) + "</span></div>";
  html += "<div class='mv-info-row'><span class='mv-info-label'>Backing Type:</span> " + escapeHtml(view.backingType || "") + "</div>";
  html += "</div>";

  // Properties & Indexes from backing type
  let backingType = null;
  if (view.backingType && window._schemaTypes) {
    for (let i in window._schemaTypes)
      if (window._schemaTypes[i].name == view.backingType) { backingType = window._schemaTypes[i]; break; }
  }

  if (backingType) {
    html += "<div class='db-detail-section'>";
    html += "<h6><i class='fa fa-list'></i> Properties</h6>";
    let propHtml = renderProperties(backingType, window._schemaTypes);
    if (propHtml == "")
      html += "<p class='text-muted' style='font-size:0.85rem;'>No properties defined.</p>";
    else {
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>Name</th><th>Defined In</th><th>Type</th><th>Storage</th><th>Mandatory</th><th>Not Null</th><th>Hidden</th><th>Read Only</th><th>Default</th><th>Min</th><th>Max</th><th>Regexp</th><th>Indexes</th><th>Actions</th></tr></thead>";
      html += "<tbody>" + propHtml + "</tbody></table></div>";
    }
    html += "</div>";

    let mvIdxHtml = renderIndexes(backingType, window._schemaTypes);
    if (mvIdxHtml != "") {
      html += "<div class='db-detail-section'>";
      html += "<h6><i class='fa fa-bolt'></i> Indexes</h6>";
      html += "<div class='table-responsive'>";
      html += "<table class='table table-sm db-detail-table'>";
      html += "<thead><tr><th>Name</th><th>Defined In</th><th>Properties</th><th>Type</th><th>Unique</th><th>Automatic</th><th>Actions</th></tr></thead>";
      html += "<tbody>" + mvIdxHtml + "</tbody></table></div>";
      html += "</div>";
    }
  }

  // Quick Actions
  html += "<div class='db-detail-section'>";
  html += "<h6><i class='fa fa-play-circle'></i> Quick Actions</h6>";
  html += "<div class='d-flex flex-wrap gap-2'>";
  html += renderMaterializedViewQuickActions(view);
  html += "</div></div>";

  $("#dbTypeDetail").html(html);

  // Auto-refresh if status is BUILDING
  if (status == "BUILDING") {
    _mvAutoRefreshInterval = setInterval(function () {
      fetchMaterializedViews(function (updatedViews) {
        let updatedView = null;
        for (let i = 0; i < updatedViews.length; i++)
          if (updatedViews[i].name == viewName) { updatedView = updatedViews[i]; break; }
        if (updatedView && (updatedView.status || "").toUpperCase() != "BUILDING") {
          clearInterval(_mvAutoRefreshInterval);
          _mvAutoRefreshInterval = null;
          showMaterializedViewDetail(viewName);
        } else if (updatedView) {
          // Update status display inline
          let newStatus = (updatedView.status || "VALID").toUpperCase();
          let newDotClass = mvStatusDotClass(newStatus);
          let newBadgeClass = mvStatusBadgeClass(newStatus);
          $(".mv-status-badge").attr("class", "mv-status-badge " + newBadgeClass).html("<span class='mv-status-dot " + newDotClass + "'></span>" + escapeHtml(newStatus));
        } else {
          clearInterval(_mvAutoRefreshInterval);
          _mvAutoRefreshInterval = null;
        }
      });
    }, 3000);
  }
}

function validateMaterializedViewName(name) {
  if (name == null || name.trim() == "")
    return "View name is required";
  if (name.indexOf(",") >= 0)
    return "View name cannot contain commas";
  if (name.indexOf("`") >= 0)
    return "View name cannot contain backticks";
  // Check against existing types
  if (window._schemaTypes) {
    for (let i in window._schemaTypes)
      if (window._schemaTypes[i].name == name)
        return "A type named '" + name + "' already exists";
  }
  // Check against existing materialized views
  if (window._schemaMaterializedViews) {
    for (let i = 0; i < window._schemaMaterializedViews.length; i++)
      if (window._schemaMaterializedViews[i].name == name)
        return "A materialized view named '" + name + "' already exists";
  }
  return null;
}

function createMaterializedView() {
  let html = "<label for='mvCreateName'>View Name <span style='color:#dc3545'>*</span></label>";
  html += "<input class='form-control mt-1' id='mvCreateName' placeholder='e.g. my_view'>";
  html += "<div id='mvCreateNameFeedback' style='font-size:0.78rem;min-height:20px;margin-bottom:8px;'></div>";
  html += "<label for='mvCreateQuery'>SQL Query <span style='color:#dc3545'>*</span></label>";
  html += "<textarea class='form-control mt-1 mb-2' id='mvCreateQuery' rows='3' placeholder='SELECT ... FROM ...' style='font-family:monospace;font-size:0.85rem;'></textarea>";
  html += "<label>Refresh Mode</label>";
  html += "<div class='d-flex gap-3 mt-1 mb-2'>";
  html += "<div class='form-check'><input class='form-check-input' type='radio' name='mvRefreshMode' id='mvModeManual' value='MANUAL' checked><label class='form-check-label' for='mvModeManual'>Manual</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='radio' name='mvRefreshMode' id='mvModeIncremental' value='INCREMENTAL'><label class='form-check-label' for='mvModeIncremental'>Incremental</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='radio' name='mvRefreshMode' id='mvModePeriodic' value='PERIODIC'><label class='form-check-label' for='mvModePeriodic'>Periodic</label></div>";
  html += "</div>";
  html += "<div id='mvPeriodicOptions' style='display:none;'>";
  html += "<label for='mvInterval'>Interval</label>";
  html += "<div class='d-flex gap-2 mt-1'>";
  html += "<input class='form-control' id='mvInterval' type='number' value='5' min='1' style='width:100px;'>";
  html += "<select class='form-select' id='mvIntervalUnit' style='width:auto;'><option value='SECOND'>Seconds</option><option value='MINUTE' selected>Minutes</option><option value='HOUR'>Hours</option></select>";
  html += "</div></div>";

  globalPrompt("Create Materialized View", html, "Create", function () {
    let name = $("#mvCreateName").val().trim();
    let error = validateMaterializedViewName(name);
    if (error) {
      globalNotify("Error", error, "danger");
      return;
    }
    let query = $("#mvCreateQuery").val().trim();
    if (query == "") {
      globalNotify("Error", "SQL query is required", "danger");
      return;
    }
    let mode = $("input[name='mvRefreshMode']:checked").val();
    let command = "CREATE MATERIALIZED VIEW " + quoteSqlName(name) + " AS " + query;
    if (mode != "MANUAL") {
      command += " REFRESH";
      if (mode == "PERIODIC") {
        let interval = parseInt($("#mvInterval").val()) || 5;
        let unit = $("#mvIntervalUnit").val() || "MINUTE";
        command += " EVERY " + interval + " " + unit;
      } else {
        command += " " + mode;
      }
    }

    let database = getCurrentDatabase();
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/command/" + encodeDatabaseName(database),
        data: JSON.stringify({
          language: "sql",
          command: command,
          serializer: "record",
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        globalNotify("Success", "Materialized view '" + name + "' created", "success");
        displaySchema();
      })
      .fail(function (jqXHR, textStatus, errorThrown) {
        globalNotifyError(jqXHR.responseText);
      });
  });

  // Wire up live validation + periodic toggle
  setTimeout(function () {
    $("#mvCreateName").on("input", function () {
      let name = $(this).val().trim();
      let feedback = $("#mvCreateNameFeedback");
      if (name == "") {
        feedback.html("");
        $(this).removeClass("is-invalid is-valid");
        return;
      }
      let error = validateMaterializedViewName(name);
      if (error) {
        feedback.html("<span style='color:#dc3545;'><i class='fa fa-circle-exclamation'></i> " + escapeHtml(error) + "</span>");
        $(this).addClass("is-invalid").removeClass("is-valid");
      } else {
        feedback.html("<span style='color:#28a745;'><i class='fa fa-circle-check'></i> Name is available</span>");
        $(this).addClass("is-valid").removeClass("is-invalid");
      }
    });
    $("input[name='mvRefreshMode']").on("change", function () {
      if ($(this).val() == "PERIODIC")
        $("#mvPeriodicOptions").show();
      else
        $("#mvPeriodicOptions").hide();
    });
  }, 200);
}

function refreshMaterializedView(name) {
  globalConfirm(
    "Refresh Materialized View",
    "Are you sure you want to refresh the materialized view '" + escapeHtml(name) + "'?",
    "info",
    function () {
      let database = getCurrentDatabase();
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/command/" + encodeDatabaseName(database),
          data: JSON.stringify({
            language: "sql",
            command: "REFRESH MATERIALIZED VIEW " + quoteSqlName(name),
            serializer: "record",
          }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          globalNotify("Success", "Materialized view '" + name + "' refreshed", "success");
          displaySchema();
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    }
  );
}

function alterMaterializedView(name) {
  let html = "<label>New Refresh Mode</label>";
  html += "<div class='d-flex gap-3 mt-1 mb-2'>";
  html += "<div class='form-check'><input class='form-check-input' type='radio' name='mvAlterMode' id='mvAlterManual' value='MANUAL' checked><label class='form-check-label' for='mvAlterManual'>Manual</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='radio' name='mvAlterMode' id='mvAlterIncremental' value='INCREMENTAL'><label class='form-check-label' for='mvAlterIncremental'>Incremental</label></div>";
  html += "<div class='form-check'><input class='form-check-input' type='radio' name='mvAlterMode' id='mvAlterPeriodic' value='PERIODIC'><label class='form-check-label' for='mvAlterPeriodic'>Periodic</label></div>";
  html += "</div>";
  html += "<div id='mvAlterPeriodicOptions' style='display:none;'>";
  html += "<label for='mvAlterInterval'>Interval</label>";
  html += "<div class='d-flex gap-2 mt-1'>";
  html += "<input class='form-control' id='mvAlterInterval' type='number' value='5' min='1' style='width:100px;'>";
  html += "<select class='form-select' id='mvAlterIntervalUnit' style='width:auto;'><option value='SECOND'>Seconds</option><option value='MINUTE' selected>Minutes</option><option value='HOUR'>Hours</option></select>";
  html += "</div></div>";

  globalPrompt("Alter Materialized View: " + name, html, "Alter", function () {
    let mode = $("input[name='mvAlterMode']:checked").val();
    let command = "ALTER MATERIALIZED VIEW " + quoteSqlName(name) + " REFRESH " + mode;
    if (mode == "PERIODIC") {
      let interval = parseInt($("#mvAlterInterval").val()) || 5;
      let unit = $("#mvAlterIntervalUnit").val() || "MINUTE";
      command += " EVERY " + interval + " " + unit;
    }

    let database = getCurrentDatabase();
    jQuery
      .ajax({
        type: "POST",
        url: "api/v1/command/" + encodeDatabaseName(database),
        data: JSON.stringify({
          language: "sql",
          command: command,
          serializer: "record",
        }),
        beforeSend: function (xhr) {
          xhr.setRequestHeader("Authorization", globalCredentials);
        },
      })
      .done(function (data) {
        globalNotify("Success", "Materialized view '" + name + "' updated", "success");
        displaySchema();
      })
      .fail(function (jqXHR, textStatus, errorThrown) {
        globalNotifyError(jqXHR.responseText);
      });
  });

  // Toggle periodic options visibility
  setTimeout(function () {
    $("input[name='mvAlterMode']").on("change", function () {
      if ($(this).val() == "PERIODIC")
        $("#mvAlterPeriodicOptions").show();
      else
        $("#mvAlterPeriodicOptions").hide();
    });
  }, 200);
}

function dropMaterializedView(name) {
  globalConfirm(
    "Drop Materialized View",
    "Are you sure you want to drop the materialized view '" + escapeHtml(name) + "'?<br>WARNING: The operation cannot be undone.",
    "warning",
    function () {
      let database = getCurrentDatabase();
      jQuery
        .ajax({
          type: "POST",
          url: "api/v1/command/" + encodeDatabaseName(database),
          data: JSON.stringify({
            language: "sql",
            command: "DROP MATERIALIZED VIEW " + quoteSqlName(name),
            serializer: "record",
          }),
          beforeSend: function (xhr) {
            xhr.setRequestHeader("Authorization", globalCredentials);
          },
        })
        .done(function (data) {
          globalNotify("Success", "Materialized view '" + name + "' dropped", "success");
          displaySchema();
        })
        .fail(function (jqXHR, textStatus, errorThrown) {
          globalNotifyError(jqXHR.responseText);
        });
    }
  );
}

// ===== Flame Graph Visualization =====

// Tooltip HTML is built from already-escaped data and kept in JS, keyed by index,
// so it is never round-tripped through a DOM attribute and re-parsed as HTML.
var flameTips = [];

function flameTipAttr(tipHtml) {
  flameTips.push(tipHtml);
  return " data-flame-tip-idx='" + (flameTips.length - 1) + "'";
}

function renderFlameGraph(plan, profile) {
  var container = $("#flameGraphContainer");
  var html = "";
  flameTips = [];

  if (profile)
    html += renderProfileBreakdown(profile);

  if (plan && plan.steps && plan.steps.length > 0) {
    var steps = plan.steps;
    var hasCostData = stepsHaveCost(steps);
    if (!hasCostData) {
      html += "<div class='flame-no-data'><i class='fa fa-info-circle'></i> Enable <b>Profile Execution</b> to see cost data in the flame graph.</div>";
    } else {
      var totalCost = computeTotalCost(steps);
      if (totalCost <= 0) {
        html += "<div class='flame-no-data'><i class='fa fa-info-circle'></i> No measurable cost recorded.</div>";
      } else {
        html += "<div class='flame-graph'>";
        html += "<div class='flame-graph-header'><i class='fa fa-fire'></i> Engine Execution Flame Graph</div>";
        html += "<div class='flame-bar flame-depth-0' style='width:100%'";
        html += flameTipAttr("Engine execution &mdash; " + escapeHtml(formatCostNanos(totalCost))) + ">";
        html += "<span class='flame-label'>Engine <small>" + formatCostNanos(totalCost) + "</small></span>";
        html += "</div>";
        html += renderFlameRow(steps, totalCost, 1);
        html += "</div>";
      }
    }
  }

  container.html(html);
  initFlameTooltips();
}

/**
 * Renders a stacked horizontal bar showing how total request time is split
 * across deserialization (payload parsing), engine execution and
 * serialization (wire-format conversion). Values come from the server-side
 * QueryProfile and reflect wall-clock nanoseconds per phase.
 */
function renderProfileBreakdown(profile) {
  var deser = profile.deserializationNanos != null ? profile.deserializationNanos : 0;
  var engine = profile.engineNanos != null ? profile.engineNanos : 0;
  var ser = profile.serializationNanos != null ? profile.serializationNanos : 0;
  var total = profile.totalNanos != null ? profile.totalNanos : (deser + engine + ser);
  if (total <= 0) return "";

  var phases = [
    { name: "Deserialization", nanos: deser, cls: "profile-seg-deser" },
    { name: "Engine",          nanos: engine, cls: "profile-seg-engine" },
    { name: "Serialization",   nanos: ser,   cls: "profile-seg-ser" }
  ];

  var html = "<div class='flame-graph profile-breakdown'>";
  html += "<div class='flame-graph-header'><i class='fa fa-stopwatch'></i> Query Profile &mdash; Total " + formatCostNanos(total) + "</div>";
  html += "<div class='profile-bar'>";
  for (var i = 0; i < phases.length; i++) {
    var p = phases[i];
    var pct = p.nanos > 0 ? (p.nanos / total * 100) : 0;
    if (pct <= 0) continue;
    var widthPct = Math.max(pct, 2);
    var tip = escapeHtml(p.name) + " &mdash; " + escapeHtml(formatCostNanos(p.nanos)) + " (" + pct.toFixed(1) + "%)";
    html += "<div class='profile-seg " + p.cls + "' style='width:" + widthPct + "%'";
    html += flameTipAttr(tip) + ">";
    html += "<span class='flame-label'>" + escapeHtml(p.name) + " <small>" + formatCostNanos(p.nanos) + "</small></span>";
    html += "</div>";
  }
  html += "</div>";
  html += "<div class='profile-legend'>";
  for (var j = 0; j < phases.length; j++) {
    var lp = phases[j];
    var lpct = lp.nanos > 0 ? (lp.nanos / total * 100) : 0;
    html += "<span class='profile-legend-item'><span class='profile-legend-swatch " + lp.cls + "'></span>";
    html += escapeHtml(lp.name) + ": <b>" + formatCostNanos(lp.nanos) + "</b> <small>(" + lpct.toFixed(1) + "%)</small></span>";
  }
  html += "</div>";
  html += "</div>";
  return html;
}

/**
 * Renders one level of the icicle chart. Each step bar's width is proportional
 * to the rootCost (the total), so a 248µs step next to a 58ms step is visually
 * tiny — which is correct. Sub-steps are rendered recursively below their parent,
 * each nested inside a wrapper whose width matches the parent bar.
 */
function renderFlameRow(steps, rootCost, depth) {
  if (!steps || steps.length == 0) return "";

  var html = "<div class='flame-row'>";
  for (var i = 0; i < steps.length; i++) {
    var step = steps[i];
    // A bar spans its whole subtree: "cost" is the step's SELF time since #7329 (-1 for a container that only
    // dispatches to its children), "totalCost" the roll-up. Sizing by self time drew a container at the minimum
    // width with its timed children squeezed inside it (issue #7391).
    var selfCost = step.cost != null ? step.cost : -1;
    var cost = stepTotalCost(step);
    var pctOfRoot = rootCost > 0 && cost > 0 ? (cost / rootCost * 100) : 0;
    var widthPct = Math.max(pctOfRoot, 1.5); // minimum 1.5% for visibility
    var depthClass = "flame-depth-" + (depth % 5);
    var name = simplifyStepName(step.name || "Step");
    var desc = step.description || "";
    var costLabel = formatCostNanos(cost);

    // Wrapper holds the bar + its children (so children sit below, constrained to parent width)
    html += "<div class='flame-cell' style='width:" + widthPct + "%'>";
    var tipHtml = escapeHtml(name) + " &mdash; " + escapeHtml(costLabel) + " (" + pctOfRoot.toFixed(1) + "% of total)";
    if (step.subSteps && step.subSteps.length > 0)
      tipHtml += "<br>self: " + escapeHtml(formatCostNanos(selfCost));
    if (desc) tipHtml += "<br>" + escapeHtml(desc);
    html += "<div class='flame-bar " + depthClass + "'";
    html += flameTipAttr(tipHtml) + ">";
    html += "<span class='flame-label'>" + escapeHtml(name) + " <small>" + costLabel + "</small></span>";
    html += "</div>";
    // Recursively render sub-steps inside this cell (inherits parent width)
    if (step.subSteps && step.subSteps.length > 0)
      html += renderFlameRow(step.subSteps, rootCost, depth + 1);
    html += "</div>";
  }
  html += "</div>";
  return html;
}

function initFlameTooltips() {
  var tip = $("#flameTooltip");
  if (tip.length == 0) {
    $("body").append("<div id='flameTooltip' class='flame-tooltip'></div>");
    tip = $("#flameTooltip");
  }
  $("[data-flame-tip-idx]").on("mouseenter", function(e) {
    var idx = parseInt($(this).attr("data-flame-tip-idx"), 10);
    tip.html(flameTips[idx] || "").css({
      left: e.pageX + 12,
      top: e.pageY - 10
    }).addClass("visible");
  }).on("mousemove", function(e) {
    tip.css({ left: e.pageX + 12, top: e.pageY - 10 });
  }).on("mouseleave", function() {
    tip.removeClass("visible");
  });
}

function stepsHaveCost(steps) {
  if (!steps) return false;
  for (var i = 0; i < steps.length; i++) {
    if (steps[i].cost != null && steps[i].cost > 0) return true;
    if (steps[i].subSteps && stepsHaveCost(steps[i].subSteps)) return true;
  }
  return false;
}

/**
 * The subtree total of one step: the server's "totalCost" roll-up when present, otherwise the sum of the
 * self costs of the step and everything under it (an older server, or a step serialized without the roll-up).
 * Both give the same number, and a container's self cost of -1 contributes nothing either way.
 */
function stepTotalCost(step) {
  if (step.totalCost != null && step.totalCost >= 0) return step.totalCost;
  // The fallback walks the subtree, and renderFlameRow asks for every node on its way down; remember the answer on
  // the node so a deep plan is summed once rather than once per ancestor.
  if (step._subtreeCost != null) return step._subtreeCost;
  var total = step.cost != null && step.cost > 0 ? step.cost : 0;
  if (step.subSteps)
    for (var i = 0; i < step.subSteps.length; i++) total += stepTotalCost(step.subSteps[i]);
  step._subtreeCost = total;
  return total;
}

/**
 * The plan's total: the roll-up of each top-level step. Summing "cost" here read the self time of a container
 * as the total, so a plain type scan - one container over timed bucket steps - came out as zero and the graph
 * reported no measurable cost on a plan that had it (issue #7391).
 */
function computeTotalCost(steps) {
  var total = 0;
  if (!steps) return 0;
  for (var i = 0; i < steps.length; i++) total += stepTotalCost(steps[i]);
  return total;
}

function simplifyStepName(name) {
  if (!name) return "Step";
  return name.replace(/ExecutionStep$/, "").replace(/Step$/, "");
}

function formatCostNanos(ns) {
  if (ns == null || ns < 0) return "n/a";
  if (ns < 1000) return ns + " ns";
  if (ns < 1000000) return (ns / 1000).toFixed(1) + " \u00B5s";
  if (ns < 1000000000) return (ns / 1000000).toFixed(1) + " ms";
  return (ns / 1000000000).toFixed(2) + " s";
}

// ===== Database Metrics Tab =====

var _dbMetricsAutoRefreshInterval = null;
var _dbMetricsCrudChart = null;

function startDbMetricsAutoRefresh() {
  stopDbMetricsAutoRefresh();
  _dbMetricsAutoRefreshInterval = setInterval(function () {
    if ($("#tab-db-metrics").hasClass("active"))
      loadDatabaseMetrics();
  }, 5000);
}

function stopDbMetricsAutoRefresh() {
  if (_dbMetricsAutoRefreshInterval) {
    clearInterval(_dbMetricsAutoRefreshInterval);
    _dbMetricsAutoRefreshInterval = null;
  }
}

function loadDatabaseMetrics() {
  let database = getCurrentDatabase();
  if (!database) return;

  jQuery.ajax({
    type: "POST",
    url: "api/v1/query/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:stats" }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).done(function (data) {
    if (data.result && data.result.length > 0)
      displayDatabaseStats(data.result[0]);
  }).fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });

  jQuery.ajax({
    type: "POST",
    url: "api/v1/query/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:materializedViews" }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).done(function (data) {
    displayMvHealth(data.result || []);
  });

  fetchGraphAnalyticalViews(function (gavs) {
    displayGavHealth(gavs || []);
  });
}

function formatNumber(n) {
  if (n == null) return "-";
  return Number(n).toLocaleString();
}

function displayDatabaseStats(stats) {
  $("#dbStatTxCommits").text(formatNumber((stats.writeTx || 0) + (stats.readTx || 0)));
  $("#dbStatTxRollbacks").text(formatNumber(stats.txRollbacks));
  $("#dbStatQueries").text(formatNumber(stats.queries));
  $("#dbStatCommands").text(formatNumber(stats.commands));
  $("#dbStatScanType").text(formatNumber(stats.scanType));
  $("#dbStatScanBucket").text(formatNumber(stats.scanBucket));
  $("#dbStatIterateType").text(formatNumber(stats.iterateType));
  $("#dbStatIterateBucket").text(formatNumber(stats.iterateBucket));
  $("#dbStatCountType").text(formatNumber(stats.countType));
  $("#dbStatCountBucket").text(formatNumber(stats.countBucket));

  // CRUD pie chart
  let crudData = [
    stats.createRecord || 0,
    stats.readRecord || 0,
    stats.updateRecord || 0,
    stats.deleteRecord || 0
  ];

  _dbMetricsCrudChart = studioChartDraw(document.querySelector("#dbStatCrudChart"), dbCrudChartOption(crudData), 200, _dbMetricsCrudChart);
}

/**
 * The ECharts option of the CRUD donut: `counts` are the create, read, update and delete operations, each slice labelled
 * with its share. With no operation at all there is nothing to divide, so the chart says so instead of drawing a ring.
 */
function dbCrudChartOption(counts) {
  var total = 0;
  for (var i = 0; i < counts.length; i++) total += counts[i];
  if (total === 0)
    return { title: { text: "No CRUD operations yet", left: "center", top: "middle", textStyle: { fontSize: 13, fontWeight: "normal" } }, series: [] };
  var names = ["Create", "Read", "Update", "Delete"];
  return {
    animation: false,
    color: ["#28a745", "#00aeee", "#ffc107", "#dc3545"],
    tooltip: { trigger: "item" },
    legend: { bottom: 0, textStyle: { fontSize: 11 } },
    series: [
      {
        name: "CRUD",
        type: "pie",
        radius: ["35%", "70%"],
        center: ["50%", "42%"],
        stillShowZeroSum: false,
        label: {
          position: "inside",
          formatter: function (params) {
            return params.percent > 0 ? Math.round(params.percent) + "%" : "";
          }
        },
        data: names.map(function (name, index) {
          return { name: name, value: counts[index] };
        })
      }
    ]
  };
}

function mvStatusBadge(status) {
  let cls = "secondary";
  if (status === "VALID") cls = "success";
  else if (status === "BUILDING") cls = "info";
  else if (status === "STALE") cls = "warning";
  else if (status === "ERROR") cls = "danger";
  return '<span class="badge bg-' + cls + '">' + escapeHtml(status) + '</span>';
}

function formatMs(ms) {
  if (ms == null || ms === 0) return "-";
  if (ms < 1000) return ms + " ms";
  return (ms / 1000).toFixed(2) + " s";
}

function displayMvHealth(views) {
  let container = $("#dbMetricsMvContainer");
  if (!views || views.length === 0) {
    container.html('<p class="text-muted">No materialized views found.</p>');
    return;
  }

  let html = '<div class="table-responsive"><table class="table table-sm table-striped">';
  html += "<thead><tr>";
  html += "<th>Name</th><th>Status</th><th>Refreshes</th>";
  html += "<th>Avg Time</th><th>Min</th><th>Max</th>";
  html += "<th>Last Duration</th><th>Errors</th><th></th>";
  html += "</tr></thead><tbody>";

  for (let i = 0; i < views.length; i++) {
    let v = views[i];
    html += "<tr>";
    html += "<td>" + escapeHtml(v.name) + "</td>";
    html += "<td>" + mvStatusBadge(v.status) + "</td>";
    html += "<td class='text-end'>" + formatNumber(v.refreshCount) + "</td>";
    html += "<td class='text-end'>" + formatMs(v.refreshAvgTimeMs) + "</td>";
    html += "<td class='text-end'>" + formatMs(v.refreshMinTimeMs) + "</td>";
    html += "<td class='text-end'>" + formatMs(v.refreshMaxTimeMs) + "</td>";
    html += "<td class='text-end'>" + formatMs(v.lastRefreshDurationMs) + "</td>";
    html += "<td class='text-end'>" + (v.errorCount > 0 ? '<span class="text-danger">' + formatNumber(v.errorCount) + '</span>' : '0') + "</td>";
    html += '<td><button class="btn btn-sm db-action-btn" data-mv-name="' + escapeHtml(v.name) + '"><i class="fa fa-sync"></i></button></td>';
    html += "</tr>";
  }

  html += "</tbody></table></div>";
  container.html(html);
  container.find(".db-action-btn[data-mv-name]").on("click", function () {
    refreshMvFromMetrics($(this).attr("data-mv-name"));
  });
}

function refreshMvFromMetrics(name) {
  let database = getCurrentDatabase();
  if (!database) return;

  jQuery.ajax({
    type: "POST",
    url: "api/v1/command/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: "REFRESH MATERIALIZED VIEW " + quoteSqlName(name) }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).done(function () {
    globalNotify("Success", "Materialized view '" + name + "' refreshed", "success");
    loadDatabaseMetrics();
  }).fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

// ===== Buckets Tab =====

var _bucketDetails = {};

function loadStorageBuckets() {
  var database = getCurrentDatabase();
  if (!database) return;

  $("#dbBucketDetailPanel").hide();
  _bucketDetails = {};

  if ($.fn.dataTable.isDataTable("#dbStorageBuckets"))
    try { $("#dbStorageBuckets").DataTable().destroy(); $("#dbStorageBuckets").empty(); } catch (e) {}

  jQuery.ajax({
    type: "POST",
    url: "api/v1/query/" + encodeDatabaseName(database),
    // Hide non-PRIMARY buckets (e.g. paired EXTERNAL_PROPERTY buckets that hold externalised property values).
    // Power users can still see them by running SELECT FROM schema:buckets directly in the Query tab.
    data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:buckets WHERE purpose = 'PRIMARY' OR purpose IS NULL" }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).done(function (data) {
    if (!data.result || data.result.length === 0) {
      $("#dbStorageBuckets").DataTable({
        paging: false, ordering: true, data: [],
        columns: [{ title: "Name" }, { title: "File ID" }, { title: "Page Size" }, { title: "Pages" }, { title: "Active" }, { title: "Deleted" }, { title: "Errors" }]
      });
      return;
    }

    var buckets = data.result;
    var pending = buckets.length;
    var detailResults = {};

    for (var i = 0; i < buckets.length; i++) {
      (function (bucket) {
        jQuery.ajax({
          type: "POST",
          url: "api/v1/query/" + encodeDatabaseName(database),
          data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:bucket:" + quoteSqlName(bucket.name) }),
          beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
        }).done(function (detailData) {
          if (detailData.result && detailData.result.length > 0)
            detailResults[bucket.name] = detailData.result[0];
        }).always(function () {
          pending--;
          if (pending === 0)
            renderBucketsDataTable(buckets, detailResults);
        });
      })(buckets[i]);
    }
  }).fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

function renderBucketsDataTable(buckets, details) {
  _bucketDetails = details;
  var tableData = [];

  for (var i = 0; i < buckets.length; i++) {
    var b = buckets[i];
    var d = details[b.name] || {};
    tableData.push([
      escapeHtml(b.name),
      b.fileId != null ? b.fileId : 0,
      d.pageSize != null ? d.pageSize : 0,
      d.totalPages != null ? d.totalPages : 0,
      d.totalActiveRecords != null ? d.totalActiveRecords : 0,
      d.totalDeletedRecords != null ? d.totalDeletedRecords : 0,
      d.totalErrors != null ? d.totalErrors : 0
    ]);
  }

  if ($.fn.dataTable.isDataTable("#dbStorageBuckets"))
    try { $("#dbStorageBuckets").DataTable().destroy(); $("#dbStorageBuckets").empty(); } catch (e) {}

  var dt = $("#dbStorageBuckets").DataTable({
    paging: false,
    ordering: true,
    order: [[0, "asc"]],
    data: tableData,
    columns: [
      { title: "Name" },
      { title: "File ID" },
      { title: "Page Size", render: function (d) { return d != 0 ? Number(d).toLocaleString() : "-"; } },
      { title: "Pages", render: function (d) { return d != 0 ? Number(d).toLocaleString() : "-"; } },
      { title: "Active", render: function (d) { return Number(d).toLocaleString(); } },
      { title: "Deleted", render: function (d) { return Number(d).toLocaleString(); } },
      { title: "Errors" }
    ]
  });

  $("#dbStorageBuckets tbody").on("click", "tr", function () {
    $("#dbStorageBuckets tbody tr").removeClass("table-active");
    $(this).addClass("table-active");
    var rowData = dt.row(this).data();
    if (!rowData) return;
    var name = $("<div>").html(rowData[0]).text();
    var detail = _bucketDetails[name] || {};
    $("#dbBucketDetailTitle").text(name);
    $("#dbBucketDetailContent").text(JSON.stringify(detail, null, 2));
    $("#dbBucketDetailPanel").show();
  });
}

// ===== Indexes Tab =====

function loadStorageIndexes() {
  var database = getCurrentDatabase();
  if (!database) return;

  $("#dbIndexDetailPanel").hide();

  if ($.fn.dataTable.isDataTable("#dbStorageIndexes"))
    try { $("#dbStorageIndexes").DataTable().destroy(); $("#dbStorageIndexes").empty(); } catch (e) {}

  // A single query carries everything the listing shows: no per-index detail query (issue #5469). The full detail, which also
  // includes the index internal statistics, is fetched lazily only for the row the user selects.
  jQuery.ajax({
    type: "POST",
    url: "api/v1/query/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:indexes" }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).done(function (data) {
    renderIndexesDataTable(data.result || []);
  }).fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

function renderIndexesDataTable(indexes) {
  var tableData = [];
  // An index whose on-disk layout predates a change the engine cannot apply in place keeps working, so this is
  // advice, not an error: the server sends the reason as `upgradeWarning` and the remedy is always REBUILD INDEX.
  var needRebuild = [];

  for (var i = 0; i < indexes.length; i++) {
    var idx = indexes[i];
    var name = escapeHtml(idx.name);
    if (idx.upgradeWarning) {
      needRebuild.push(idx);
      name =
        "<i class='fa fa-exclamation-triangle text-warning me-1' title='" +
        escapeHtml(idx.upgradeWarning) +
        "'></i>" +
        name;
    }
    // an index that is a member of a multi-label index (CREATE FULLTEXT/VECTOR INDEX ... FOR (n:A|B)) is queried by that name
    if (idx.multiTypeIndex) name += " <span class='text-muted small'>(" + escapeHtml(idx.multiTypeIndex) + ")</span>";
    tableData.push([
      name,
      escapeHtml(idx.indexType || "-"),
      escapeHtml(idx.typeName || "-"),
      idx.fileId != null ? idx.fileId : "-",
      escapeHtml(idx.size || "-"),
      idx.unique ? "Yes" : "No",
      idx.compacting ? "Yes" : "No",
      idx.valid != null ? (idx.valid ? "Yes" : "No") : "-"
    ]);
  }

  renderIndexUpgradeWarningBanner(needRebuild);

  if ($.fn.dataTable.isDataTable("#dbStorageIndexes"))
    try { $("#dbStorageIndexes").DataTable().destroy(); $("#dbStorageIndexes").empty(); } catch (e) {}

  var dt = $("#dbStorageIndexes").DataTable({
    paging: false,
    ordering: true,
    order: [[0, "asc"]],
    data: tableData,
    columns: [
      { title: "Name" },
      { title: "Type" },
      { title: "Type Name" },
      { title: "File ID" },
      { title: "Size" },
      { title: "Unique" },
      { title: "Compacting" },
      { title: "Valid" }
    ]
  });

  $("#dbStorageIndexes tbody").on("click", "tr", function () {
    $("#dbStorageIndexes tbody tr").removeClass("table-active");
    $(this).addClass("table-active");
    var rowData = dt.row(this).data();
    if (!rowData) return;
    var name = $("<div>").html(rowData[0]).text();
    var database = getCurrentDatabase();

    $("#dbIndexDetailTitle").text(name);
    $("#dbIndexDetailContent").text("Loading...");
    $("#dbIndexDetailPanel").show();

    jQuery.ajax({
      type: "POST",
      url: "api/v1/query/" + encodeDatabaseName(database),
      // The name is back-tick quoted: auto-derived compound-index names carry a comma, e.g. `MyType[propA,propB]`.
      data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:index:" + quoteSqlName(name) }),
      beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
    }).done(function (detailData) {
      var detail = detailData.result && detailData.result.length > 0 ? detailData.result[0] : {};
      $("#dbIndexDetailContent").text(JSON.stringify(detail, null, 2));
    }).fail(function (jqXHR) {
      $("#dbIndexDetailContent").text("");
      globalNotifyError(jqXHR.responseText);
    });
  });
}

// Renders the advisory banner above the index listing. The rows are per-bucket sub-indexes, so they are grouped by
// the type index name the user actually rebuilds, and identical advice for several indexes is shown once.
function renderIndexUpgradeWarningBanner(needRebuild) {
  var banner = $("#dbIndexUpgradeWarning");
  if (!needRebuild || needRebuild.length == 0) {
    banner.hide().empty();
    return;
  }

  var byMessage = {};
  for (var i = 0; i < needRebuild.length; i++) {
    var idx = needRebuild[i];
    var names = byMessage[idx.upgradeWarning];
    if (names == null) names = byMessage[idx.upgradeWarning] = [];
    var name = idx.typeIndexName || idx.name;
    if (names.indexOf(name) < 0) names.push(name);
  }

  // The header states no remedy and no severity, because the groups below no longer share either. One index may only
  // be missing what a newer layout buys, another may be returning fewer records than a scan (#5802), and a third may
  // simply not have been verifiable at startup. Each message carries its own consequence and its own remedy - saying
  // "should be rebuilt" up here would overstate the mildest case and understate the worst.
  var html = "<div><i class='fa fa-exclamation-triangle me-1'></i><strong>Some indexes need attention.</strong> " +
    "Each note below says what is wrong and what to do about it.</div>";

  for (var message in byMessage) {
    var names = byMessage[message].sort();
    html += "<div class='mt-2'>" + escapeHtml(message) + "</div><ul class='mb-0 mt-1'>";
    for (var n = 0; n < names.length; n++)
      html += "<li><code>REBUILD INDEX `" + escapeHtml(names[n]) + "`</code></li>";
    html += "</ul>";
  }

  banner.html(html).show();
}

// ===== Dictionary Tab =====

function loadStorageDictionary() {
  var database = getCurrentDatabase();
  if (!database) return;

  if ($.fn.dataTable.isDataTable("#dbStorageDictTable"))
    try { $("#dbStorageDictTable").DataTable().destroy(); $("#dbStorageDictTable").empty(); } catch (e) {}

  jQuery.ajax({
    type: "POST",
    url: "api/v1/query/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: "SELECT FROM schema:dictionary" }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).done(function (data) {
    if (data.result && data.result.length > 0) {
      var dict = data.result[0];
      $("#dbStorageDictEntries").text(dict.totalEntries != null ? dict.totalEntries.toLocaleString() : "-");
      $("#dbStorageDictPages").text(dict.totalPages != null ? dict.totalPages.toLocaleString() : "-");

      var entries = dict.entries || {};
      var tableData = [];
      var keys = Object.keys(entries);
      for (var i = 0; i < keys.length; i++)
        tableData.push([escapeHtml(keys[i]), entries[keys[i]]]);

      $("#dbStorageDictTable").DataTable({
        paging: false,
        ordering: true,
        order: [[1, "asc"]],
        data: tableData,
        columns: [
          { title: "Name" },
          { title: "ID" }
        ]
      });
    }
  }).fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

// ===== Links Tab (issue #15819) =====

function databaseLinkCommand(database, command) {
  return jQuery.ajax({
    type: "POST",
    url: "api/v1/command/" + encodeDatabaseName(database),
    data: JSON.stringify({ language: "sql", command: command }),
    beforeSend: function (xhr) { xhr.setRequestHeader("Authorization", globalCredentials); },
  }).fail(function (jqXHR) {
    globalNotifyError(jqXHR.responseText);
  });
}

function loadDatabaseLinks() {
  let database = getCurrentDatabase();
  if (!database) return;

  // Never the links of the previous database under the name of this one: Drop acts on what is listed
  $("#dbLinksList").html("");
  databaseLinkCommand(database, "SELECT FROM schema:databaseLinks").done(function (data) {
    if (getCurrentDatabase() === database)
      $("#dbLinksList").html(renderDatabaseLinks(database, data.result || []));
  });
}

function renderDatabaseLinks(database, links) {
  if (links.length === 0)
    return "<p>The database has no links.</p>";

  let html = "<table class='table table-striped table-sm'><thead><tr><th scope='col'>Number</th>" +
    "<th scope='col'>Database</th><th scope='col'>Status</th><th scope='col'><span class='visually-hidden'>Actions</span></th></tr></thead><tbody>";
  for (const link of links)
    html += "<tr><td>" + escapeHtml(String(link.id)) + "</td><td>" + escapeHtml(link.database) + "</td><td>" +
      (link.available ? "Available" : "Not available") + "</td><td class='text-end'><button class='btn btn-sm db-action-btn'" +
      studioAction("dropDatabaseLink", [database, link.database]) + " aria-label='Drop the link to " + escapeHtml(link.database) + "'>" +
      "<i class='fa fa-trash'></i> Drop</button></td></tr>";
  return html + "</tbody></table>";
}

function createDatabaseLink() {
  let database = getCurrentDatabase();
  if (!database) {
    globalNotify("Error", "Database not selected", "danger");
    return;
  }

  let options = "";
  for (const name of globalDatabaseList || [])
    if (name !== database)
      options += "<option value='" + escapeHtml(name) + "'></option>";

  let html = "<label for='inputLinkDatabase'>Database to link:</label>" +
    "<input class='form-control mt-1 mb-2' id='inputLinkDatabase' list='linkDatabases' autocomplete='off' data-enter-click='globalModalConfirmBtn'>" +
    "<datalist id='linkDatabases'>" + options + "</datalist>" +
    "<label for='inputLinkDirection'>Direction:</label>" +
    "<select class='form-select mt-1' id='inputLinkDirection'><option value='both' selected>Both directions</option>" +
    "<option value='one'>Only from " + escapeHtml(database) + "</option></select>" +
    "<div class='form-text'>Edges of a bidirectional type need both directions.</div>";

  globalPrompt("Create a database link", html, "Create", function (values) {
    let target = (values["inputLinkDatabase"] || "").trim();
    if (target === "") {
      globalNotify("Error", "The database to link is required", "danger");
      return;
    }

    let oneWay = values["inputLinkDirection"] === "one";
    databaseLinkCommand(database, "CREATE DATABASE LINK TO " + quoteSqlName(target) + (oneWay ? " UNIDIRECTIONAL" : "")).done(loadDatabaseLinks);
  });
}

function dropDatabaseLink(database, target) {
  globalConfirm(
    "Drop database link",
    "Are you sure you want to drop the link of the database <b>" + escapeHtml(database) + "</b> to <b>" + escapeHtml(target) + "</b>?<br>" +
      "The link in the opposite direction, if there is one, stays.<br>" +
      "The edges that cross it stay stored, and cannot be followed until a link to the same database is created again.",
    "warning",
    function () {
      databaseLinkCommand(database, "DROP DATABASE LINK TO " + quoteSqlName(target)).done(loadDatabaseLinks);
    },
  );
}
