var globalWidgetExpanded = {};

function _globalModalIcon(icon) {
  if (icon === "error" || icon === "danger")
    return '<i class="fa fa-circle-exclamation" style="color:#dc3545;font-size:1.2rem"></i>';
  if (icon === "warning")
    return '<i class="fa fa-triangle-exclamation" style="color:#ffc107;font-size:1.2rem"></i>';
  if (icon === "info")
    return '<i class="fa fa-circle-info" style="color:#0dcaf0;font-size:1.2rem"></i>';
  if (icon === "success")
    return '<i class="fa fa-circle-check" style="color:#28a745;font-size:1.2rem"></i>';
  return '';
}

function globalAlert(title, text, icon, callback) {
  if (!icon) icon = "error";

  var el = document.getElementById('globalModal');
  var label = document.getElementById('globalModalLabel');
  var iconEl = document.getElementById('globalModalIcon');
  var body = document.getElementById('globalModalBody');
  var footer = document.getElementById('globalModalFooter');

  label.textContent = title || '';
  iconEl.innerHTML = _globalModalIcon(icon);
  body.innerHTML = text || '';
  footer.innerHTML = '<button type="button" class="btn btn-primary" data-bs-dismiss="modal">OK</button>';

  var modal = bootstrap.Modal.getOrCreateInstance(el);

  function onHidden() {
    el.removeEventListener('hidden.bs.modal', onHidden);
    if (callback) callback();
  }
  el.addEventListener('hidden.bs.modal', onHidden);

  modal.show();
}

function globalConfirm(title, text, icon, yes, no) {
  var el = document.getElementById('globalModal');
  var label = document.getElementById('globalModalLabel');
  var iconEl = document.getElementById('globalModalIcon');
  var body = document.getElementById('globalModalBody');
  var footer = document.getElementById('globalModalFooter');

  label.textContent = title || '';
  iconEl.innerHTML = _globalModalIcon(icon);
  body.innerHTML = text || '';

  var confirmed = false;
  footer.innerHTML =
    '<button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>' +
    '<button type="button" class="btn btn-primary" id="globalModalConfirmBtn">Yes</button>';

  var modal = bootstrap.Modal.getOrCreateInstance(el);

  var confirmBtn = document.getElementById('globalModalConfirmBtn');
  function onConfirm() {
    confirmed = true;
    modal.hide();
  }
  confirmBtn.addEventListener('click', onConfirm);

  function onHidden() {
    el.removeEventListener('hidden.bs.modal', onHidden);
    confirmBtn.removeEventListener('click', onConfirm);
    if (confirmed) {
      if (yes) yes();
    } else {
      if (no) no();
    }
  }
  el.addEventListener('hidden.bs.modal', onHidden);

  modal.show();
}

function globalPrompt(title, bodyHtml, confirmText, callback) {
  var el = document.getElementById('globalModal');
  var label = document.getElementById('globalModalLabel');
  var iconEl = document.getElementById('globalModalIcon');
  var body = document.getElementById('globalModalBody');
  var footer = document.getElementById('globalModalFooter');

  label.textContent = title || '';
  iconEl.innerHTML = '';
  body.innerHTML = bodyHtml || '';

  var confirmed = false;
  var inputValues = {};
  footer.innerHTML =
    '<button type="button" class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>' +
    '<button type="button" class="btn btn-primary" id="globalModalConfirmBtn">' + (confirmText || 'OK') + '</button>';

  var modal = bootstrap.Modal.getOrCreateInstance(el);

  var confirmBtn = document.getElementById('globalModalConfirmBtn');
  function onConfirm() {
    confirmed = true;
    // Capture input values before hiding the modal
    var inputs = body.querySelectorAll('input, textarea, select');
    for (var i = 0; i < inputs.length; i++)
      if (inputs[i].id) inputValues[inputs[i].id] = inputs[i].value;
    modal.hide();
  }
  confirmBtn.addEventListener('click', onConfirm);

  function onHidden() {
    el.removeEventListener('hidden.bs.modal', onHidden);
    confirmBtn.removeEventListener('click', onConfirm);
    if (confirmed && callback) callback(inputValues);
  }
  el.addEventListener('hidden.bs.modal', onHidden);

  modal.show();

  // Focus first input in body if present
  var firstInput = body.querySelector('input, textarea');
  if (firstInput)
    setTimeout(function() { firstInput.focus(); }, 200);
}

/** The title and the message a failed command's response shows: [title, message]. */
function globalErrorNotification(response) {
  try {
    let json = JSON.parse(response);

    let title = json.error ? json.error : "Error";
    let message = json.detail ? json.detail : "Error on execution of the command";

    return [title, message];
  } catch (e) {
    return ["Error", response];
  }
}

function globalNotifyError(response) {
  let notification = globalErrorNotification(response);
  globalNotify(notification[0], notification[1], "danger");
}


function globalActivateTab(tab) {
  $('.nav a[href="#' + tab + '"]')?.tab("show");
}

function globalSetCookie(key, value, expiry) {
  var expires = new Date();
  expires.setTime(expires.getTime() + expiry * 24 * 60 * 60 * 1000);
  document.cookie = key + "=" + value + ";expires=" + expires.toUTCString() + ";path=/";
}

function globalGetCookie(key) {
  var keyValue = document.cookie.match("(^|;) ?" + key + "=([^;]*)(;|$)");
  return keyValue ? keyValue[2] : null;
}

function globalEraseCookie(key) {
  var keyValue = globalGetCookie(key);
  globalSetCookie(key, keyValue, "-1");
  return keyValue;
}

function escapeHtml(unsafe) {
  if (unsafe == null) return null;

  // an exact number (studioParseJson) is an object whose toJSON gives its digits, so JSON.stringify prints it unquoted
  if (typeof unsafe === "object") unsafe = JSON.stringify(unsafe);
  else unsafe = unsafe.toString();

  return unsafe.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#039;");
}

/**
 * Encodes a database name so it can be used as a path segment of the `api/v1/...` endpoints.
 *
 * A database name is free-form: it may contain `/`, `#`, `?`, `&`, a space or a quote, all of which change the meaning of a
 * URL when concatenated raw. This is the only correct encoder for that position - `escapeHtml()` is an HTML-entity encoder
 * and turns `a&b` into the different database name `a&amp;b`, which the server answers with a 404 (issue #6830).
 *
 * A missing name encodes to the empty string rather than to the literal "null", so the request fails as a malformed URL
 * instead of quietly addressing a database called `null`.
 */
function encodeDatabaseName(database) {
  return encodeURIComponent(database == null ? "" : database);
}

/**
 * Wraps a schema object name (bucket, index, type) in back-ticks so it can be embedded in a SQL command even when it carries
 * characters that are not valid in a bare identifier - e.g. the comma in the auto-derived compound-index name `Type[propA,propB]`.
 *
 * Inside a back-tick quoted identifier a backslash escapes the character that follows it, so both metacharacters have to be
 * escaped. Escaping only the back-tick would leave a name ending in a backslash able to consume the closing back-tick, and the
 * SQL that followed the identifier would be absorbed into the name.
 */
function quoteSqlName(name) {
  return "`" + String(name).replace(/[\\`]/g, "\\$&") + "`";
}

/**
 * The value `object` holds under `key` as an own property, or undefined. Used for maps keyed by a type or property name, which is
 * free-form: on a plain object `map["constructor"]` or `map["toString"]` answers a function that is not an entry.
 */
function ownProperty(object, key) {
  return Object.prototype.hasOwnProperty.call(object, key) ? object[key] : undefined;
}

/**
 * Wraps a value in single quotes so it can be embedded in a SQL command as a string literal. A backslash is the escape
 * character inside the literal, so both the backslash and the quote are escaped with one (`\d+` becomes `'\\d+'`, `it's`
 * becomes `'it\'s'`); a quote doubled the way ANSI SQL does it is not read as an escaped quote by this parser.
 */
function quoteSqlString(value) {
  return "'" + String(value).replace(/[\\']/g, "\\$&") + "'";
}

/**
 * The elements of a jQuery collection whose attribute `attribute` is exactly `value`.
 *
 * A database or type name is free-form, so it must never be spliced into an attribute selector such as `li[data-db="NAME"]`:
 * a quote in the name ends the selector's value early and jQuery throws a syntax error (a database named `a"b` stopped the
 * whole Studio from loading, a type named `it's` stopped a permission row from being added). The comparison is made on the
 * attribute itself, so no name can change what is being asked.
 */
function filterByAttribute(elements, attribute, value) {
  return elements.filter(function () {
    return $(this).attr(attribute) === value;
  });
}

/**
 * Whether the `<select>` holds an option whose value is exactly `value`. The value is a database or type name, so it is
 * compared as it is and never spliced into an `option[value="..."]` selector (see filterByAttribute).
 */
function hasOptionWithValue(select, value) {
  return filterByAttribute(select.find("option"), "value", value).length > 0;
}

function arrayRemove(array, predicate) {
  for (var i = 0; i < array.length; i++) {
    if (predicate(array[i])) {
      return array.splice(i, 1);
    }
  }
}

function arrayRemoveAll(array, predicate) {
  var removed = [];

  for (var i = 0; i < array.length; ) {
    if (predicate(array[i])) {
      removed.push(array.splice(i, 1));
      continue;
    }
    i++;
  }
  return removed;
}

function globalStorageLoad(key, defaultValue) {
  let value = localStorage.getItem(key);
  return value == null ? defaultValue : value;
}

function globalStorageSave(key, value) {
  localStorage.setItem(key, value);
}

function globalToggleCheckbox(element) {
  $(element).prop("checked", !$(element).prop("checked"));
}

function globalToggleCheckboxAndSave(element, storageKey) {
  let checked = !$(element).prop("checked");
  $(element).prop("checked", checked);
  globalStorageSave(storageKey, checked);
}

function globalCheckboxAndSave(element, storageKey) {
  let checked = $(element).prop("checked");
  $(element).prop("checked", checked);
  globalStorageSave(storageKey, checked);
}

function globalTogglePanel(panelId1, panelId2, panelId3, panelId4, panelId5) {
  $("#" + panelId1).collapse("toggle");
  if (panelId2) $("#" + panelId2).collapse("toggle");
  if (panelId3) $("#" + panelId3).collapse("toggle");
  if (panelId4) $("#" + panelId4).collapse("toggle");
  if (panelId5) $("#" + panelId5).collapse("toggle");
  return false;
}

function globalToggleWidget(panelId, expandButtonId) {
  if ($("#" + panelId).hasClass("show")) {
    $("#" + expandButtonId).removeClass("fa-minus");
    $("#" + expandButtonId).addClass("fa-plus");
    globalWidgetExpanded[panelId] = false;
  } else {
    $("#" + expandButtonId).removeClass("fa-plus");
    $("#" + expandButtonId).addClass("fa-minus");
    globalWidgetExpanded[panelId] = true;
  }
  globalTogglePanel(panelId);
  return false;
}

function saveAs(blob, filename) {
  if (window.navigator.msSaveOrOpenBlob) {
    window.navigator.msSaveBlob(blob, filename);
  } else {
    const elem = window.document.createElement("a");
    elem.href = window.URL.createObjectURL(blob);
    elem.download = filename;
    document.body.appendChild(elem);
    elem.click();
    document.body.removeChild(elem);
  }
}

/**
 * Copies text to the clipboard and returns a Promise that settles once it is done: resolved on success, rejected when
 * the browser refused. Every copy button must go through this function (issue #10239).
 *
 * The async Clipboard API exists only in a secure context (https, or http on localhost): on a plain-http page served
 * from any other host navigator.clipboard is undefined. In that case, or when the API rejects, it falls back to
 * document.execCommand("copy") on a temporary textarea, which works everywhere a click can trigger it.
 */
function copyTextToClipboard(text) {
  const value = text == null ? "" : String(text);

  const legacyCopy = function () {
    return new Promise(function (resolve, reject) {
      // inside an open modal the textarea must live in the modal, or Bootstrap's focus trap steals the selection;
      // with stacked modals the last one open is the one on top
      const openModals = document.querySelectorAll(".modal.show");
      const host = openModals.length > 0 ? openModals[openModals.length - 1] : document.body;
      const previouslyFocused = document.activeElement;
      const area = document.createElement("textarea");
      area.value = value;
      area.setAttribute("readonly", "");
      // no aria-hidden: the textarea takes focus, and Chrome warns about a focused aria-hidden element
      area.style.position = "fixed";
      area.style.fontSize = "16px"; // iOS Safari zooms the page on focusing anything smaller
      area.style.top = "0";
      area.style.left = "-9999px";
      area.style.opacity = "0";
      host.appendChild(area);

      let copied = false;
      try {
        area.focus();
        area.select();
        area.setSelectionRange(0, value.length);
        copied = document.execCommand("copy");
      } catch (e) {
        copied = false;
      }

      host.removeChild(area);
      if (previouslyFocused && previouslyFocused.focus) previouslyFocused.focus();

      if (copied) resolve();
      else reject(new Error("Unable to copy to the clipboard"));
    });
  };

  // when the async API rejects, legacyCopy() runs a microtask later: that is fine, transient user activation outlasts
  // it by several seconds, so execCommand("copy") is still honoured. Do not "simplify" it into the same call.
  if (navigator.clipboard && navigator.clipboard.writeText) {
    try {
      return navigator.clipboard.writeText(value).catch(legacyCopy);
    } catch (e) {
      return legacyCopy();
    }
  }
  return legacyCopy();
}

function base64ToBlob(base64Image) {
  const parts = base64Image.split(";base64,");
  const imageType = parts[0].split(":")[1];
  const decodedData = window.atob(parts[1]);
  const uInt8Array = new Uint8Array(decodedData.length);
  for (let i = 0; i < decodedData.length; ++i) {
    uInt8Array[i] = decodedData.charCodeAt(i);
  }
  return new Blob([uInt8Array], { type: imageType });
}

function getURLParameter(param) {
  var sPageURL = window.location.search.substring(1);
  var sURLVariables = sPageURL.split("&");
  for (var i = 0; i < sURLVariables.length; i++) {
    var paramName = sURLVariables[i].split("=");
    if (paramName[0] == param) return paramName[1];
  }
}

function globalFormatDouble(x, decimals) {
  if (typeof x == "undefined") return "";

  if (typeof decimals == "undefined") decimals = 3;

  let transformed = globalFormatDoubleNoCommas(x, decimals);

  let pos = transformed.indexOf(".");
  let integer = pos > -1 ? transformed.substr(0, pos) : transformed;
  let decimal = pos > -1 ? transformed.substr(pos) : "";

  return integer.replace(/\B(?=(\d{3})+(?!\d))/g, ",") + decimal;
}

function globalFormatDoubleNoCommas(x, decimals) {
  if (typeof x == "undefined") return "";

  if (decimals == undefined) decimals = 2;

  x = x.toString();
  var sep = x.indexOf(".");

  if (decimals > 0) {
    if (sep == -1) x += ".";

    for (let i = 0; i < decimals; ++i) {
      x += "0";
    }
  }

  sep = x.indexOf(".");
  if (sep > -1) {
    if (decimals == 0) x = x.substring(0, sep);
    else x = x.substring(0, sep + decimals + 1);
  }

  return x;
}

function globalFormatSpace(value) {
  if (typeof value == "undefined" || value == "") return "0";
  if (value > 1000000000000) return globalFormatDouble(value / 1000000000000) + "TB";
  if (value > 1000000000) return globalFormatDouble(value / 1000000000) + "GB";
  if (value > 1000000) return globalFormatDouble(value / 1000000) + "MB";
  if (value > 1000) return globalFormatDouble(value / 1000) + "KB";
  return value;
}

/**
 * JSON numbers the browser cannot hold exactly. JSON.parse reads every number as a double, so a LONG above 2^53 (a snowflake
 * id, a hash) or a DECIMAL with more than 15 significant digits that the server sent exactly came out rounded in the table,
 * the Json tab, the graph and the record editor (9007199254740993 shown as 9007199254740992, -9223372036854775808 as
 * -9223372036854776000, 12345678901234567890.123456789 as 12345678901234567000).
 *
 * studioParseJson() is the parser of every Studio request (see the ajax converter below). A number whose double would not
 * print as the digits the server sent is kept as an exact number: an object that prints as the server's text (toString,
 * JSON.stringify through JSON.rawJSON, the table's escapeHtml) and still counts as its approximation in arithmetic (valueOf,
 * the charts). Every other number stays a plain number. A browser that lacks the source text of a number (JSON.parse reviver
 * context) or JSON.rawJSON, which prints it back unquoted, parses as before: a wrapper whose JSON form were a string would
 * make the record editor write an untouched field as text.
 *
 * The wrapper is marked with a symbol key: a property of a record with the same name, which is plain JSON, cannot carry it.
 */
function studioExactNumber(source) {
  const wrapper = {
    toString: function () {
      return source;
    },
    valueOf: function () {
      return Number(source);
    },
    toJSON: function () {
      return JSON.rawJSON(source);
    },
  };
  wrapper[Symbol.for("arcadedb.studio.exactNumber")] = true;
  return wrapper;
}

function studioIsExactNumber(value) {
  return value !== null && typeof value === "object" && value[Symbol.for("arcadedb.studio.exactNumber")] === true;
}

// The digits and the decimal exponent of a number's text, without sign, leading or trailing zeros: two texts of the same
// number have the same form ("1.0" and "1", "0.10" and "0.1").
function studioNumberForm(text) {
  const parts = text.replace(/^-/, "").toLowerCase().split("e");
  const mantissa = parts[0];
  let exponent = parts.length > 1 ? parseInt(parts[1], 10) : 0;
  const dot = mantissa.indexOf(".");
  const integerLength = dot < 0 ? mantissa.length : dot;
  let digits = mantissa.replace(".", "");
  const leading = /^0*/.exec(digits)[0].length;
  digits = digits.substring(leading).replace(/0+$/, "");
  if (digits === "") return "0";
  return digits + "e" + (exponent + integerLength - leading);
}

function studioParseJson(text) {
  // a number needs more than 15 significant digits to be rounded: no run of 16 digits (a point may split it) means none is
  if (typeof text !== "string" || !/\d[\d.]{15,}/.test(text)) return JSON.parse(text);

  let withSource = false;
  JSON.parse("1", function (key, value, context) {
    withSource = context != null && context.source === "1";
    return value;
  });
  if (!withSource || typeof JSON.rawJSON !== "function") return JSON.parse(text);

  return JSON.parse(text, function (key, value, context) {
    if (typeof value === "number" && (!isFinite(value) || studioNumberForm(context.source) !== studioNumberForm(String(value))))
      return studioExactNumber(context.source);
    return value;
  });
}

if (typeof $ !== "undefined" && $.ajaxSetup) $.ajaxSetup({ converters: { "text json": studioParseJson } });

// Studio reads the RIDs of linked databases, #<link>:<bucket>:<position>: the server refuses an answer that holds one to a client that
// does not say so (issue #15819). Never sent to another site, where a header of ours would only cost a CORS preflight.
function declareLinkedRids(options, originalOptions, jqXHR) {
  if (!options.crossDomain) jqXHR.setRequestHeader("X-ArcadeDB-Linked-RIDs", "true");
}

if (typeof $ !== "undefined" && $.ajaxPrefilter) $.ajaxPrefilter(declareLinkedRids);

// Whether a RID, or the element id of a lightweight edge, is of a record of a linked database. Such a record is read-only from here.
function isLinkedRid(rid) {
  return /^#\d+:\d+:-?\d+/.test(String(rid));
}
