document.addEventListener("DOMContentLoaded", () => {
  const selectAllRows = document.getElementById("select-all-rows");
  const selectAllColumns = document.getElementById("select-all-columns");

  if (selectAllRows) {
    selectAllRows.addEventListener("change", (e) => {
      document.querySelectorAll(".row-check").forEach((cb) => {
        cb.checked = e.target.checked;
      });
    });
  }

  if (selectAllColumns) {
    selectAllColumns.addEventListener("change", (e) => {
      document.querySelectorAll(".col-check").forEach((cb) => {
        cb.checked = e.target.checked;
      });
    });
  }
});