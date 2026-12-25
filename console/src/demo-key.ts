// Only the synthetic manual namespace is safe to put into a console URL.
// Keys belonging to an arbitrary cache client or a timed run stay private.
export function isManualProfileKey(key: string | null | undefined): key is string {
  const match=key?.match(/^profile-demo:manual:(?:overview:)?([1-9]\d{0,4})$/);
  return !!match&&match[0]===key&&Number(match[1])<=10000;
}
export function manualKeyLink(key:string|undefined,region?:string):string|undefined {
  if(!isManualProfileKey(key))return undefined;
  const query=new URLSearchParams({demoKey:key});
  if(region)query.set('region',region);
  return `/data?${query}`;
}
