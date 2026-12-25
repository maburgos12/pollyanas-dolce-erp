/* Read-only orchestration; deliberately receives no writer/export capability. */
(function(root,factory){
  if(typeof module==='object' && module.exports) module.exports=factory();
  else root.LocalExcelReader=factory();
})(typeof globalThis!=='undefined'?globalThis:this,function(){
  'use strict';
  function tiles(meta){
    let total=0;const result=[];
    if(!Array.isArray(meta.sheets)||meta.sheets.length>100)throw Error('Inventario inválido.');
    meta.sheets.forEach((s,sheet)=>{
      if(!['row','col','rows','cols'].every(k=>Number.isInteger(s[k])&&s[k]>=0)||
        s.row+s.rows>1048576||s.col+s.cols>16384)throw Error('Dimensiones inválidas.');
      total+=s.rows*s.cols;
      if(total>8000000)throw Error('El libro supera ocho millones de celdas; no se leerá parcialmente.');
      const width=Math.min(s.cols,2000),height=width?Math.max(1,Math.floor(2000/width)):1;
      for(let row=s.row;row<s.row+s.rows;row+=height){
        for(let col=s.col;col<s.col+s.cols;col+=width){
          result.push({sheet,row,col,rows:Math.min(height,s.row+s.rows-row),cols:Math.min(width,s.col+s.cols-col)});
        }
      }
    });
    return result;
  }
  async function scan(native,api,progress,cancelled,id){
    let changed=false,started=false;
    const remove=await native.watch(()=>{changed=true});
    try{
      const workbook=await native.identity(), metadata=await native.metadata();
      if(typeof metadata.isDirty!=='boolean'||metadata.autoSave!==true)throw Error('Se requiere estado de guardado verificable y Autoguardado activo.');
      const plan=tiles(metadata);
      await api('/reconcile/start',{id,workbook,metadata});started=true;
      for(const pass_ of [1,2]){
        for(let index=0;index<plan.length;index++){
          if(cancelled()||changed)throw Error('Lectura cancelada o libro modificado; inicia un nuevo cotejo.');
          if(await native.identity()!==workbook)throw Error('Cambió el libro activo.');
          const tile=plan[index],data=await native.block(metadata.sheets[tile.sheet],tile);
          await api('/reconcile/block/'+id,{pass_,index,data:{sheet:tile.sheet,row:tile.row,col:tile.col,...data}});
          progress((pass_-1)*plan.length+index+1,2*plan.length);
        }
      }
      if(cancelled()||changed)throw Error('Lectura interrumpida o libro modificado.');
      return await api('/reconcile/finish/'+id,{workbook:await native.identity(),metadata:await native.metadata(),changed});
    }catch(error){
      if(started){try{await api('/reconcile/cancel/'+id)}catch(_){/* Receipt remains incomplete; never resume. */}}
      throw error;
    }finally{await remove()}
  }
  return {scan,tiles};
});
