import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {FreshnessEvidence,ProfileFreshness,verifiedFreshness,type FreshnessReport} from './benchmark-freshness';

const report:FreshnessReport={profile_id:1,state:'verified',mutation_state:'applied',expected_city:'Paris',previous_city:'Paris',requested_city:'Rome',
  started_at:'2026-12-24T00:00:00Z',finished_at:'2026-12-24T00:00:01Z',
  invalidations:[{view:'basic',key:'profile-demo:manual:1',status:'deleted'},{view:'overview',key:'profile-demo:manual:overview:1',status:'deleted'}],
  steps:(['basic','overview'] as const).flatMap(view=>(['before_direct','before_fill','before_hit','after_direct','after_miss','after_hit'] as const).map(stage=>{
    const before=stage.startsWith('before'),direct=stage.endsWith('direct'),hit=stage.endsWith('hit');
    return {view,stage,source:direct?'direct':hit?'hit':'miss',db_selects:hit?0:1,city:before?'Paris':'Rome',
      payload_sha256:(view==='basic'?(before?'a':'b'):(before?'c':'d')).repeat(64),payload_bytes:100,matches_direct:direct?undefined:true};
  }))};
describe('synthetic profile freshness',()=>{
  it('only marks real matching read sequences as verified',()=>{
    expect(verifiedFreshness(report)).toBe(true);
    const markup=renderToStaticMarkup(<FreshnessEvidence report={report}/>);
    expect(markup).toContain('Verified');
    expect(markup).toContain('zero SELECTs');
    expect(markup).toContain('profile-demo:manual:overview:1');
    const changed={...report,steps:report.steps.map(s=>s.view==='overview'&&s.stage==='after_miss'?{...s,source:'hit',db_selects:0}:s)};
    expect(verifiedFreshness(changed)).toBe(false);
    const incorrect=renderToStaticMarkup(<FreshnessEvidence report={changed}/>);
    expect(incorrect).toContain('Incomplete');
    expect(incorrect).not.toContain('zero SELECTs');
    expect(verifiedFreshness({...report,state:'incomplete',mutation_state:'unknown'})).toBe(false);
  });
  it('requires explicit current read and a different city before update',()=>{
    const markup=renderToStaticMarkup(<ProfileFreshness disabled={false} onBusy={()=>{}}/>);
    expect(markup).toContain('Demo profile #1');
    expect(markup).toContain('Read city');
    expect(markup).toContain('disabled="">Change city and verify');
    expect(markup).toContain('city is retained until you change it back');
  });
});
