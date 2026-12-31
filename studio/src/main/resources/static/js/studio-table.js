// The metadata columns, which the table shows at the start (@rid, @type) and at the end (@in, @out) of a row.
var TABLE_METADATA_COLUMNS = ["@rid", "@type", "@cat", "@props", "@in", "@out"];

// The column names of a result, in the order the table shows them: @rid and @type first, the other columns in the order they
// first appear in a row, @in and @out last. A column is a property name, which is free-form: it may be `constructor`,
// `toString` or `__proto__`, so the names are kept in a Set: in a plain object the members of Object.prototype already answer
// truthy, and a column with one of those names was never created.
function tableColumnNames(records) {
  const seen = new Set();
  for (const row of records) for (const name of Object.keys(row)) seen.add(name);

  const ordered = [];
  if (seen.has("@rid")) ordered.push("@rid");
  if (seen.has("@type")) ordered.push("@type");
  for (const name of seen) if (!TABLE_METADATA_COLUMNS.includes(name)) ordered.push(name);
  if (seen.has("@in")) ordered.push("@in");
  if (seen.has("@out")) ordered.push("@out");
  return ordered;
}

// The value a row holds under a column name, or undefined when the row has no such column: a row that lacks `constructor`
// must not answer with Object's constructor function.
function tableCellValue(row, name) {
  return Object.prototype.hasOwnProperty.call(row, name) ? row[name] : undefined;
}

function renderTable() {
  if (globalResultset == null) return;

  let tableTruncateColumns = $("#tableTruncateColumns").prop("checked");
  if (tableTruncateColumns == null) {
    let saved = globalStorageLoad("table.truncateColumns");
    if (saved == null) tableTruncateColumns = true; // DEFAULT
    else tableTruncateColumns = saved == "true";
  }
  let tableTruncateColumnsChecked = tableTruncateColumns;
  if (tableTruncateColumnsChecked == true) tableTruncateColumnsChecked = "checked";
  else tableTruncateColumnsChecked = "";

  let tableFitInPage = $("#tableFitInPage").prop("checked");
  if (tableFitInPage == null) {
    let saved = globalStorageLoad("table.fitInPage");
    if (saved == null) tableFitInPage = false; // DEFAULT
    else tableFitInPage = saved == "true";
  }
  let tableFitInPageChecked = tableFitInPage;
  if (tableFitInPageChecked == true) tableFitInPageChecked = "checked";
  else tableFitInPageChecked = "";

  if (tableFitInPage == true) $("#result").css({ width: "100%", "min-width": "", "table-layout": "fixed", "white-space": "normal" });
  else $("#result").css({ width: "max-content", "min-width": "100%", "table-layout": "auto", "white-space": "nowrap" });
  // A new render rebuilds the header, so the column widths the user dragged are gone
  $("#result").removeClass("col-resized").toggleClass("truncate-cells", tableTruncateColumns == true);

  let tablePageLength = parseInt(globalStorageLoad("table.pageLength"));
  if (isNaN(tablePageLength)) tablePageLength = 20;

  if ($.fn.dataTable.isDataTable("#result"))
    try {
      $("#result").DataTable().destroy();
      $("#result").empty();
    } catch (e) {}

  splitViewTableRendered();

  var tableColumns = [];
  var tableRecords = [];

  if (globalResultset.records.length > 0) {
    let orderedColumns = tableColumnNames(globalResultset.records);

    for (let i in orderedColumns) {
      if (orderedColumns[i] == "@rid" || orderedColumns[i] == "@in" || orderedColumns[i] == "@out")
        tableColumns.push({
          title: escapeHtml(orderedColumns[i]),
          render: function (data, type, full) {
            return $("<div/>").html(data).text();
          },
        });
      else
        tableColumns.push({
          title: escapeHtml(orderedColumns[i]),
          defaultContent: "",
          // A long value is cut by the cell's width (CSS), so resizing the column shows more of it; the whole value is in the tooltip.
          // Every string cell has it: the stylesheet cuts by width (30ch), not by a count of characters, so a short value of wide glyphs
          // is cut too. cellData is the value already passed through escapeHtml() (see the rows below), so parsing it as HTML only turns
          // the entities back into text and creates no element, and a value with no "&" has none to turn back.
          createdCell: function (td, cellData) {
            if (!tableTruncateColumns || typeof cellData !== "string") return;
            td.title = cellData.indexOf("&") < 0 ? cellData : $("<div/>").html(cellData).text();
          },
          // Use explicit text rendering to properly display special characters (#1602)
          render: function (data, type, full) {
            if (type === "display" || type === "filter") {
              // For display and filtering, use HTML-escaped text
              return data;
            }
            // For sorting, export, etc., return the raw text
            return $("<div/>").html(data).text();
          },
        });
    }

    if (orderedColumns.length == 0) return;

    for (let i in globalResultset.records) {
      let row = globalResultset.records[i];

      let record = [];
      for (let i in orderedColumns) {
        let colName = orderedColumns[i];
        let value = tableCellValue(row, colName);

        if (colName == "@rid" && value != null) {
          //RID
          value = "<a class='link'" + studioAction("openRecordEditorFromTable", [value]) + ">" + escapeHtml(value) + "</a>";
        } else if ((colName == "@in" || colName == "@out") && typeof value === "string" && value.charAt(0) === "#") {
          //RID reference (edges only; on vertices these are numeric counts)
          value = "<a class='link'" + studioAction("openRecordEditorFromTable", [value]) + ">" + escapeHtml(value) + "</a>";
        }

        if (value == null) value = "<null>";
        record.push(escapeHtml(value));
      }
      tableRecords.push(record);
    }
  }

  if (globalResultset.records.length > 0) {
    const dataTable = $("#result").DataTable({
      orderCellsTop: true,
      fixedHeader: tableFitInPage,
      paging: true,
      pageLength: tablePageLength,
      lengthChange: true,
      columns: tableColumns,
      data: tableRecords,
      deferRender: true,
      autoWidth: tableFitInPage,
      dom: "<Blf>rt<ip>",
      order: [],
      lengthMenu: [
        [10, 20, 50, 100, -1],
        ["10", "20", "50", "100", "all"],
      ],
      buttons: [
        { extend: "copy", text: "<i class='fas fa-copy'></i> Copy" },
        { extend: "excel", text: "<i class='fas fa-file-excel'></i> Excel" },
        { extend: "csv", text: "<i class='fas fa-file-csv'></i> CSV" },
        { extend: "print", text: "<i class='fas fa-print'></i> Print", orientation: "landscape" },
      ],
      initComplete: function () {
        let api = this.api();
        $(api.table().container()).find("input").attr("autocomplete", "off");

        let wrapper = $(api.table().container());

        // Build custom export dropdown (defer to ensure buttons are in DOM)
        setTimeout(function () {
          let exportHtml = "<div class='dt-export-dropdown'>";
          exportHtml += "<button class='dt-export-btn'" + studioAction("toggleExportMenu", [STUDIO_ARG_THIS]) + " title='Export'><i class='fa fa-arrow-up-from-bracket'></i></button>";
          exportHtml += "<div class='dt-export-menu'></div>";
          exportHtml += "</div>";

          let exportEl = $(exportHtml);
          let menu = exportEl.find(".dt-export-menu");

          // Move DataTables buttons into the dropdown menu
          wrapper.find(".dt-buttons button, .dt-buttons a").each(function () {
            $(this).removeClass("dt-button btn-secondary").addClass("dt-export-menu-item");
            menu.append($(this));
          });
          wrapper.find(".dt-buttons").remove();

          // Insert export dropdown after search
          let searchBox = wrapper.find(".dt-search");
          if (searchBox.length)
            searchBox.after(exportEl);
          else
            wrapper.prepend(exportEl);

          // Fullscreen toggle: insert before search so that with float:right it lands on the rightmost edge
          let fullscreenHtml = "<div class='dt-fullscreen-wrapper'>";
          fullscreenHtml += "<button id='toggleTableFullscreenBtn' type='button' class='dt-fullscreen-btn fullscreen-toggle-btn'" + studioAction("toggleWorkareaFullscreen") + " title='Maximize'>";
          fullscreenHtml += "<i class='fa fa-expand'></i><i class='fa fa-compress'></i>";
          fullscreenHtml += "</button></div>";
          let fullscreenEl = $(fullscreenHtml);
          if (searchBox.length)
            searchBox.before(fullscreenEl);
          else
            wrapper.prepend(fullscreenEl);
        }, 50);

        attachColumnResizers($("#result"));
      },
    });

    dataTable.on("length.dt", function (e, settings, len) {
      globalStorageSave("table.pageLength", len);
    });

    // Copy already shows its own "copied to clipboard" tooltip; the file-based exports save
    // silently in the background, so let the user know it actually happened.
    dataTable.on("buttons-action", function (e, buttonApi, dtApi, node, config) {
      if (config.extend === "copy") return;
      const label = config.extend === "print" ? "sent to print" : "exported";
      globalNotify("Export", "Table " + label + " successfully", "success");
    });

    $(".dt-length").css("padding", "7px");
    $(".dt-search").css("padding", "7px");
  }

  // FORCE RESET OF THE SEARCH FIELD
  $("#result_filter>label>input").val("");
}

// Adds a drag handle on the right edge of every header cell so the user can
// resize individual columns. When the first column is resized the table is
// switched to `table-layout: fixed` so further column widths are stable.
function attachColumnResizers($table) {
  if (!$table || !$table.length) return;

  $table.find("thead th").each(function () {
    let $th = $(this);
    if ($th.find(".col-resizer").length) return;

    let $grip = $("<span class='col-resizer' title='Drag to resize column'></span>");
    $th.append($grip);

    $grip.on("mousedown", function (e) {
      e.preventDefault();
      e.stopPropagation();

      let startX = e.pageX;
      let startWidth = $th.outerWidth();

      // Freeze every column at its current width so only the resized one moves.
      if (!$table.hasClass("col-resized")) {
        $table.find("thead th").each(function () {
          let $c = $(this);
          let w = $c.outerWidth();
          $c.css({ width: w + "px", "min-width": w + "px" });
        });
        $table.css("table-layout", "fixed").addClass("col-resized");
      }

      $grip.addClass("resizing");
      $("body").addClass("col-resizing");

      $(document).on("mousemove.colresize", function (ev) {
        let delta = ev.pageX - startX;
        let newW = Math.max(40, startWidth + delta);
        $th.css({ width: newW + "px", "min-width": newW + "px" });
      });

      $(document).on("mouseup.colresize", function () {
        $(document).off("mousemove.colresize mouseup.colresize");
        $grip.removeClass("resizing");
        $("body").removeClass("col-resizing");
      });
    });

    // Prevent the click from triggering DataTables column sort.
    $grip.on("click", function (e) {
      e.stopPropagation();
    });
  });
}

function toggleExportMenu(btn) {
  let menu = $(btn).siblings(".dt-export-menu");
  let isOpen = menu.hasClass("open");

  // Close any open export menus
  $(".dt-export-menu").removeClass("open");

  if (!isOpen) {
    // Position menu below the button using fixed positioning
    let rect = btn.getBoundingClientRect();
    menu.css({
      top: rect.bottom + 4 + "px",
      left: (rect.right - menu.outerWidth()) + "px"
    });
    menu.addClass("open");
    // Recalc left after menu is visible and has width
    let menuWidth = menu.outerWidth();
    menu.css("left", (rect.right - menuWidth) + "px");

    // Close on outside click
    $(document).one("click", function (e) {
      if (!$(e.target).closest(".dt-export-dropdown").length)
        $(".dt-export-menu").removeClass("open");
    });
  }
}
