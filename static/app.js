document.addEventListener("DOMContentLoaded", () => {
  const selectAllRows = document.getElementById("select-all-rows");
  const selectAllColumns = document.getElementById("select-all-columns");

  if (selectAllRows) {
    selectAllRows.addEventListener("change", (event) => {
      const checked = event.target.checked;
      document.querySelectorAll(".row-check").forEach((checkbox) => {
        checkbox.checked = checked;
      });
    });
  }

  if (selectAllColumns) {
    selectAllColumns.addEventListener("change", (event) => {
      const checked = event.target.checked;
      document.querySelectorAll(".col-check").forEach((checkbox) => {
        checkbox.checked = checked;
      });
    });
  }
});
