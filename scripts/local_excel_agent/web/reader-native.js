/* global Excel */
'use strict';
// This adapter contains reads and event subscriptions only. Never pass the writer to scan().
function createNativeReader(identity) {
  return {
    identity,
    metadata: async () => Excel.run(async context => {
      const book=context.workbook, sheets=book.worksheets;
      book.load('isDirty,autoSave');
      sheets.load('items/id,items/name,items/visibility,items/position');
      await context.sync();
      const ordered=sheets.items.slice().sort((a,b)=>a.position-b.position);
      const ranges=ordered.map(s=>s.getUsedRangeOrNullObject(true));
      ranges.forEach(r=>r.load('rowIndex,columnIndex,rowCount,columnCount'));
      await context.sync();
      return {isDirty:book.isDirty,autoSave:book.autoSave,externalTargets:null,
        sheets:ordered.map((s,i)=>({id:s.id,name:s.name,visibility:s.visibility,
          row:ranges[i].isNullObject?0:ranges[i].rowIndex,col:ranges[i].isNullObject?0:ranges[i].columnIndex,
          rows:ranges[i].isNullObject?0:ranges[i].rowCount,cols:ranges[i].isNullObject?0:ranges[i].columnCount}))};
    }),
    block: async (sheet,tile) => Excel.run(async context => {
      const range=context.workbook.worksheets.getItem(sheet.id).getRangeByIndexes(tile.row,tile.col,tile.rows,tile.cols);
      range.load('values,formulas,valueTypes,numberFormat');
      await context.sync();
      return {values:range.values,formulas:range.formulas,valueTypes:range.valueTypes,numberFormat:range.numberFormat};
    }),
    watch: async changed => {
      const handlers=[];
      await Excel.run(async context => {
        const sheets=context.workbook.worksheets;
        for(const event of [sheets.onChanged,sheets.onAdded,sheets.onDeleted,sheets.onFormatChanged,
                            context.workbook.onAutoSaveSettingChanged]) handlers.push(event.add(changed));
        await context.sync();
      });
      return async()=>{
        if(!handlers.length)return;
        await Excel.run(handlers[0].context,async context=>{
          handlers.forEach(h=>h.remove());await context.sync();
        });
      };
    }
  };
}
