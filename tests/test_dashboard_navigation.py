"""Offline regression checks for dashboard state and the demo directory."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SKILL=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(SKILL/"scripts"))
from dashboard import snapshot
from dispatch import Fixture
from trace_queue import Ready,TraceQueue


class DashboardNavigation(unittest.TestCase):
    def test_demo_discovery_does_not_mix_into_regular_work(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            file=root/"fixture"
            file.write_text(json.dumps({"rows":{"east":{"raw.events":[{"id":1}]}}}))
            for name in ("demo","work"):
                q=TraceQueue(root/"private"/name,Fixture(file))
                q.enqueue([Ready(name,"east","SELECT id FROM raw.events")])
                self.assertEqual([j["name"] for j in snapshot(root)["jobs"]],[name])

    def test_header_layout_is_independent_of_the_current_tab(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        css,body=html.split("</style>",1)
        header=body.split("</header>",1)[0]
        self.assertEqual(header.count("data-tab="),3)
        self.assertIn('id="hud"',header)
        self.assertNotRegex(css,r":has\(#(?:lineage|overview|requests)[^{]*?(?:header|#hud|nav|\.brand|\.live)\b")

    def test_mind_map_is_home_and_details_float_above_it(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        self.assertIn("let graphMode='mindmap'",html)
        self.assertNotIn("parallelBoard",html)
        self.assertNotIn("并行追溯",html)
        self.assertEqual(html.count('id="targetPick" class="mindFind" aria-haspopup="dialog" aria-controls="tablePanel"'),1)
        self.assertEqual(html.count('${directoryTrigger}'),2)
        self.assertNotIn('浏览目录',html)
        self.assertNotIn('id="mindSearch"',html)
        self.assertRegex(html,r'#mindPanel\{\s*position:absolute')
        self.assertIn("graphMode='single';selected=matches[0].table",html)

    def test_directory_is_an_overlay_with_independent_results(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        drawer=html.split('<dialog id="tablePanel"',1)[1].split('</dialog>',1)[0]
        self.assertIn('aria-labelledby="directoryTitle"',drawer)
        self.assertIn('id="closeDirectory"',drawer)
        self.assertIn('id="filterGrid" hidden',drawer)
        self.assertIn('id="findTable" type="search" autofocus',drawer)
        self.assertRegex(html,r'#tablePanel\{[^}]*position:fixed;inset:0 0 0 auto')
        self.assertRegex(html,r'#tableList\{[^}]*overflow:auto')
        self.assertNotIn("$('targetPick').getBoundingClientRect()",html)
        self.assertIn("if($('tablePanel').open)return;",html)
        self.assertNotIn("$('tablePanel').hidePopover()",html)

    @unittest.skipUnless(shutil.which("node"),"JavaScript runtime required")
    def test_directory_tabs_keep_search_and_scroll_independent(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        source=html[html.index("function resetDirectory("):html.index("function filterDirectory(")]
        subprocess.run(["node","-"],input=source+r"""
const assert=require("node:assert/strict");
const directoryPages=new Map(),directoryKeys=["warehouse"];
const controls={findTable:{value:"#2363"},tableList:{scrollTop:144},warehouse:{value:"DWD"},
 filterGrid:{hidden:false},moreDirectory:{setAttribute(){}}};
const $=id=>controls[id];
let directorySource="双零",mapMode="targets";
function tableList(){controls.tableList.scrollTop=0}
switchDirectory("all");
assert.equal(controls.findTable.value,"");
assert.equal(controls.tableList.scrollTop,0);
controls.findTable.value="demo";
controls.tableList.scrollTop=256;
switchDirectory("targets");
assert.equal(controls.findTable.value,"#2363");
assert.equal(controls.tableList.scrollTop,144);
switchDirectory("all");
assert.equal(controls.findTable.value,"demo");
assert.equal(controls.tableList.scrollTop,256);
resetDirectory(false);
switchDirectory("targets");
assert.equal(controls.warehouse.value,"DWD");
assert.equal(directorySource,"双零");
resetDirectory();
assert.equal(controls.warehouse.value,"");
assert.equal(controls.filterGrid.hidden,true);
assert.equal(directoryPages.size,0);
""",text=True,check=True)

    @unittest.skipUnless(shutil.which("node"),"JavaScript runtime required")
    def test_directory_highlights_only_tables_in_current_results(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        source=[]
        for name in ("mindLookup","mindTables","tableList"):
            start=html.index("function "+name+"(")
            source.append(html[start:html.index("\n}",start)+2])
        subprocess.run(["node","-"],input="\n".join(source)+r"""
const assert=require('node:assert/strict');
const controls={},$=id=>controls[id]??={setAttribute(){},querySelector(){return {}},classList:{toggle(){}},contains(){return false}};
const list=[{table:'app.users',field:'amount',row:'13'},{table:'app.users',field:'amount_tax',row:'130'},
            {table:'dm.users',field:'amount',row:'42'}];
const targets=()=>list,targetName=r=>r.table+'.'+r.field,graphMode='mindmap';
const counts=new Map(),data={edges:[['raw.src','app.users']]},document={activeElement:null};
const mind={status:new Set(['app.users','raw.src'])},directoryKeys=[],esc=String,num=String,fieldOption=targetName;
const fieldMatches=(r,q)=>targetName(r).includes(q);
const filterDirectory=(rows,q)=>rows.filter(r=>(!directorySource||r.table===directorySource)&&
 (q.startsWith('#')?r.row===q.slice(1):targetName(r).includes(q)));
let mapMode='targets',directorySource='',directoryHTML='',directoryMatches=null,highlight;
function mindHighlight(){highlight=directoryMatches}
const type=q=>{$('findTable').value=q;tableList(true)};
assert.deepEqual(mindTables(counts,[{table:'out',first:'db.orphan',otherOrigins:['db.branch.a']}],[]),
 new Set(['out','db.orphan','db.branch']));
type('raw.src');
assert.equal(mapMode,'all');
assert.deepEqual(highlight,new Set(['raw.src']));
type('amount');
assert.equal(mapMode,'targets');
assert.deepEqual(highlight,new Set(['app.users','dm.users']));
assert.match($('tableCount').textContent,/匹配 3 .*图中 1 张表/);
directorySource='dm.users';
tableList();
assert.deepEqual(highlight,new Set(['dm.users']));
assert.match($('tableCount').textContent,/不在当前导图范围/);
directorySource='';
type('#13');
assert.equal($('tableList').innerHTML,'app.users.amount');
type('missing');
assert.equal(highlight.size,0);
type('');
assert.equal(highlight,null);
""",text=True,check=True)

    def test_preview_is_in_a_separate_dock_below_the_canvas(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        start=html.index('<div class="network" id="network">')
        network,dock=html[start:html.index('`;',start)].split('<div id="nodeDock">')
        self.assertTrue(network.strip().endswith('</div></div>'))
        for name in ('pathCaptions','routeTip','routeDetail','routeInputs','lineInfo'):
            self.assertIn(f'id="{name}"',dock)
        self.assertIn('#routeTip{contain:size;',html)
        self.assertNotRegex(html,r'#(?:routeTip|pathCaptions|routeDetail)\s*\{[^}]*position:\s*(fixed|absolute)')

    @unittest.skipUnless(shutil.which("node"),"JavaScript runtime required")
    def test_queue_symbols_and_help(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        menu=html.split('id="mindMenu" popover',1)[1].split('<button class="btn" id="expand"',1)[0]
        self.assertIn('id="mindKeys"',menu)
        self.assertIn('id="mindGuide"',menu)
        self.assertIn('popovertarget="mindMenu"',html)
        self.assertNotIn('append(enginePanel)',html.split("function mindBoard()",1)[1].split("function mindLookup(",1)[0])
        source=[]
        for name in ("mindQueue","mindLookup"):
            start=html.index("function "+name+"(")
            source.append(html[start:html.index("\n}",start)+2])
        subprocess.run(["node","-"],input="\n".join(source)+r"""
const assert=require('node:assert/strict');
const alpha={env:'alpha',engine:'PRESTO',state:'active'};
const beta={env:'beta',engine:'SPARK',state:'waiting'};
const busy=mindQueue([beta,alpha,alpha]);
assert.deepEqual(busy,mindQueue([alpha,beta]));
assert.match(busy.cls,/mindRunning/);
assert.match(busy.cls,/mindWaiting/);
assert.doesNotMatch(busy.cls,/mindMixed/);
assert.match(busy.style,/alpha-node.*beta-node.*--fill:.*alpha-node.*card/);
assert.equal(busy.label,'环境 A PRESTO 运行 · 环境 B SPARK 排队');
assert.match(mindQueue([alpha,{...alpha,state:'waiting'}]).cls,/mindMixed/);
assert.match(mindQueue([beta]).style,/--fill:.*card/);
assert.doesNotMatch(mindQueue([alpha]).style,/card/);
for(const state of ['done','linked','review','failed'])assert.equal(mindQueue([{...beta,state}]),null);
const scope={status:new Map([['a','active'],['b','waiting']]),queues:new Map([['a',busy],['b',mindQueue([beta])]]),query:'',traces:[]};
assert.deepEqual(mindLookup({...scope,filter:'waiting'}).tables,['a','b']);
assert.deepEqual(mindLookup({...scope,filter:'active'}).tables,['a']);
""",text=True,check=True)

    @unittest.skipUnless(shutil.which("node"),"JavaScript runtime required")
    def test_mind_refresh_and_related_scope(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        self.assertIn('id="mindRelated" type="checkbox"',html)
        source=[]
        for name in ("dependencyRanks","orderMindColumns","mindAnchors","mindModel","mindGap","mindLayout"):
            start=html.index("function "+name+"(")
            source.append(html[start:html.index("\n}",start)+2])
        subprocess.run(["node","-"],input="\n".join(source)+r"""
const assert=require('node:assert/strict');
const edges=[['src','a'],['src','b'],['a','dest'],['b','dest'],['unused','b'],
 ['plan','unused'],['legacy','dest'],['leaf','legacy'],['other','src']];
const anchors=mindAnchors(['src'],[{table:'dest',coverage:{prior:{direct:['legacy']}}}]);
const build=(e=edges,t=[],scope=null,root='')=>mindModel(e,t,new Set(['dest']),root,scope);
const related=build(edges,[],anchors);
assert.equal(related.scopeSize,9);
assert.deepEqual(new Set(related.depth.keys()),new Set(['src','a','b','dest','legacy']));
assert.deepEqual(related.links,[...edges.slice(0,4),edges[6]]);
assert.deepEqual(related.up.get('b'),new Set(['src']));
assert.deepEqual(build(edges,[],anchors,'b').links,[edges[1]]);
assert(build(edges,[],new Set([...anchors,'plan'])).depth.has('unused'));
assert(!related.depth.has('unused'));
assert.deepEqual(mindAnchors([], [{table:'out',reads:['r'],first:'f',checks:[['c','col','equal']],
 sampleProof:{sources:{s:'matched'},dimension:'dim'},coverage:{both:['x'],single:['y']}}]),
 new Set(['out','r','f','c','s','dim','x','y']));
const layout=(m,prev,w=1250,h=555)=>mindLayout(m.columns,w,h,prev,m);
const base=build(),start=layout(base);
const stable=(prev,next)=>{
 for(const [t,p] of prev.points)if(next.points.get(t)?.level===p.level)assert.deepEqual(next.points.get(t),p,t)
};
const verify=({bands,points,height},columns)=>{
 assert.equal(points.size,columns.flat().length);
 columns.forEach((items,i)=>{
  const band=bands[i];
  items.forEach((t,j)=>{
   const p=points.get(t),r=p.pitch/2;
   assert.equal(p.level,i);
   assert(p.x-r>=band.left-.1&&p.x+r<=band.left+band.width+.1);
   assert(p.y-r>=44&&p.y+r<=height-28);
   for(const u of items.slice(j+1)){
    const q=points.get(u);
    assert(Math.max(Math.abs(p.x-q.x),Math.abs(p.y-q.y))>=(p.pitch+q.pitch)/2-.1,t+' vs '+u)
   }
  })
 })
};
const added=build([...edges,['fresh','plan']],['isolated']);
const next=layout(added,start);
stable(start,next);
assert.equal(next.bands.length,start.bands.length+1);
verify(next,added.columns);
const middle=build([...edges,['src','mid'],['mid','a']]);
const moved=layout(middle,next);
stable(next,moved);
assert.equal(moved.points.get('src').level,3);
assert(!moved.points.has('isolated'));
verify(moved,middle.columns);
assert.deepEqual(layout(middle,moved,775),layout(middle,null,775));
assert.deepEqual(layout(middle,moved,1250,405),layout(middle,null,1250,405));
const columns=[48,76,80,87,27,43,47,43,40,34,15,32,13,14,4,9].map((n,i)=>Array.from({length:n},(_,k)=>i+'-'+k));
const full=mindLayout(columns,1250,555);
for(let i=0;i<columns.length;i++){
 const more=columns.map((c,j)=>i===j?[...c,'extra']:c);
 const refresh=mindLayout(more,1250,555,full);
 stable(full,refresh);
 verify(refresh,more);
 assert.deepEqual(mindLayout(more,1250,555,refresh),refresh)
}
const crowded=columns.map((c,i)=>i===1?[...c,...Array.from({length:180},(_,k)=>'new'+k)]:c);
const dense=mindLayout(crowded,1250,555,full);
verify(dense,crowded);
for(const [t,p] of full.points)if(p.level!==1)assert.deepEqual(dense.points.get(t),p);
""",text=True,check=True)

    @unittest.skipUnless(shutil.which("node"),"JavaScript runtime required")
    def test_dashboard_functions(self):
        html=(SKILL/"assets/dashboard.html").read_text()
        def function(name):
            start=html.index("function "+name+"(")
            return html[start:html.index("\n}",start)+2]
        source="\n".join(function(k) for k in ("syncLocation","visibleLayers","originLabel","ledgerStatus","paintMap","positionMap","zoomMap","focusNode",
                      "dependencyRanks","orderMindColumns","mindBetween","mindModel","mindFirstPaths","mindFirstWires","mindTrail","mindLayout","mindRole","mindLabel","mindCurve","mindStreams","mindFlow","upstreamIndex","upstream","hoverRoute","hoverBranches","hoverFields","clearPreview","previewRoute","statusLabels","tableStatus","mapKeys",
                      "positionMindPanel","tableActivity","liveColumns","mindWork",
                      "mindLookup","mindOrigin","mindSnapshot","restoreMindScroll","mindBack","mindSelect"))
        subprocess.run(["node","-"],input=source+r"""
const assert=require('node:assert/strict');
let previewNode=null;
let data={},batch='2028-01-01',tab='lineage';
const elements={network:{clientWidth:1360,clientHeight:490},graph:{querySelector:()=>({})},
                density:{},zoom:{},plane:{style:{}},lineage:{hidden:false}};
const $=id=>elements[id]||(id==='batch'?{value:batch}:null),document={querySelector:()=>({dataset:{tab}})};
const location={href:'http://localhost/?row=90&other=keep'};
const history={replaceState:(_a,_b,url)=>location.href=url.href};
let trace={row:'80',source:'双零'};
syncLocation(trace,'full');
const params=()=>new URL(location.href).searchParams;
assert.equal(params().get('row'),'80');
assert.equal(params().get('source'),'双零');
assert.equal(params().get('layout'),'full');
assert.equal(params().get('other'),'keep');
batch='';syncLocation(null,'mindmap');
assert.equal(params().get('view'),'mindmap');
for(const key of ['row','source','layout','batch'])assert(!params().has(key));
{
 const links=[['x','left'],['x','right'],['x','via'],['via','left'],['a','x'],['b','x'],
              ['a','b'],['c','a'],['d','c'],['ring1','ring2'],['ring2','ring1']];
 const roots=new Set(['left','right','other','x']);
 const m=mindModel(links,['alone'],roots,'');
 const expected=new Set([...links.flat(),'alone','other']);
 assert.deepEqual(new Set(m.columns.flat()),expected);
 assert.equal(m.columns.flat().length,expected.size);
 // A target can itself feed other targets. Direct shortcuts do not flatten it.
 assert.equal(m.depth.get('x'),2);
 assert.equal(m.depth.get('d'),6);
 assert(m.columns[6].includes('d'));
 assert.deepEqual(m.cycles,new Set(['ring1','ring2']));
 assert.equal(m.depth.get('alone'),0);
 assert.deepEqual(mindModel([...links].reverse(),['alone'],new Set(['other']),'').columns,m.columns);
 assert.equal(mindLabel({model:m,roots},'x'),'L2 · 入口');
 assert(mindRole({model:m,roots},'x').includes('mindTarget'));
 assert(!mindRole({model:m,roots},'alone').includes('mindTarget'));
 assert(mindRole({model:m,roots},'ring1').includes('mindCycle'));
 // Field-level and single-table tracing still use the shortest hop count.
 assert.equal(upstream('left',upstreamIndex(links)).depth.get('x'),1);
 const cycle=mindModel([['a','b'],['b','a'],['b','out'],['in','a'],['self','self']],[],new Set(['a']),'');
 assert.deepEqual(cycle.columns.map(c=>[...c].sort()),[['out','self'],['a','b'],['in']]);
 assert.deepEqual(cycle.cycles,new Set(['a','b','self']));
 assert.deepEqual(mindLookup({model:cycle,query:'',filter:'cycle',status:cycle.depth,traces:[]}).tables,['a','b','self']);
 for(const [a,b] of m.links)assert(m.cycles.has(a)?m.depth.get(a)===m.depth.get(b):m.depth.get(a)>m.depth.get(b));
 assert.deepEqual(m.links,links);
 const {trail,inputs}=mindTrail(m,'x');
 assert.deepEqual(trail,new Set(['x','left','via','right']));
 assert.deepEqual(inputs,new Set(['a','b']));
 assert.equal(mindTrail(m,'ring2').trail.size,2);
 const branch=mindModel(links,['alone'],roots,'right');
 assert.deepEqual(new Set(branch.depth.keys()),new Set(['right','x','a','b','c','d']));
 assert.deepEqual(mindTrail(branch,'x').trail,new Set(['x','right']));
 assert.equal(branch.links.length,6);
 assert.equal(branch.depth.get('x'),1);
 const linked=mindBetween(m,'left','x');
 assert.equal(linked.hops,1);
 assert.equal(linked.direction,'上游');
 assert.deepEqual(linked.trail,new Set(['left','via','x']));
 assert.equal(mindBetween(m,'x','left').direction,'下游');
 assert.equal(mindBetween(m,'right','left').hops,null);
 assert.equal(mindBetween(m,'left','ring1').hops,null);
 assert.equal(mindBetween(cycle,'a','b').direction,'同一环路');
 assert.deepEqual(mindBetween(cycle,'out','in').trail,new Set(['in','out','b','a']));
 const fork=mindModel([['src','a'],['src','b'],['a','dest'],['b','dest'],['other','b']],[],new Set(),'');
 assert.equal(mindBetween(fork,'src','dest').hops,2);
 assert.deepEqual(mindBetween(fork,'src','dest').trail,new Set(['src','a','b','dest']));
 const crossing=mindModel([['z','a'],['y','b'],['x','c']],[],new Set(),'');
 assert.deepEqual(crossing.columns[0].map(t=>[...crossing.up.get(t)][0]),crossing.columns[1]);
 assert.deepEqual(mindModel([...links].reverse(),['alone'],roots,'').columns,m.columns);
 assert.deepEqual(mindModel([],[],new Set(),'').columns,[]);
 const deep=mindModel(Array.from({length:12000},(_,i)=>['t'+(i+1),'t'+i]),[],new Set(['t10']),'');
 assert.equal(deep.depth.get('t12000'),12000);
 const sizes=[48,76,80,87,27,43,47,43,40,34,15,32,13,14,4,9];
 const columns=sizes.map((n,i)=>Array.from({length:n},(_,k)=>i+'-'+k));
 for(const [w,h] of [[1250,490],[1440,820],[480,340]]){
  const {width,height,points,bands}=mindLayout(columns,w,h);
  if(w>=1250)assert.equal(width,w);
  assert.equal(points.size,612);
  for(const [level,items] of columns.entries()){
   const band=bands[level];
   for(const [k,t] of items.entries()){
    const p=points.get(t);
    assert(p.x-p.pitch/2>=band.left-.1&&p.x+p.pitch/2<=band.left+band.width+.1);
    assert(p.y-p.pitch/2>=44&&p.y+p.pitch/2<=height-28);
    for(const other of items.slice(k+1)){
     const q=points.get(other);
     assert(Math.max(Math.abs(p.x-q.x),Math.abs(p.y-q.y))>=p.pitch-.1);
    }
   }
  }
 }
 const {points:positions,width}=mindLayout(m.columns,1250,510);
 const curve=([a,b])=>mindCurve(positions.get(b),positions.get(a),width);
 for(const edge of links)assert(!/NaN|undefined/.test(curve(edge)));
 assert.notEqual(curve(['ring1','ring2']),curve(['ring2','ring1']));
 const states=new Map([['x','active'],['right','waiting'],['a','done']]);
 const streams=()=>mindStreams(links,states,curve);
 const live=()=>streams().active;
 const rightLink=curve(['x','right']);
 assert.equal(streams().waiting,'');
 // Both inputs and all three downstream links remain independently visible.
 assert.equal(live().split('M').length-1,5);
 states.set('x','done');
 assert.equal(live(),'');
 assert.equal(streams().waiting,rightLink);
 assert.match(mindFlow(streams()),/queuePulse/);
 states.set('right','active');
 assert.equal(streams().waiting,'');
 assert.doesNotMatch(mindFlow(streams()),/queuePulse/);
 assert.equal(live(),rightLink);
 states.set('right','failed');
 assert.equal(mindFlow(streams()),'');
 states.set('a','waiting');states.set('b','active');
 const mixed=mindStreams([['a','x'],['b','x']],states,curve);
 assert.equal(mixed.waiting,curve(['a','x']));
 assert.equal(mixed.active,curve(['b','x']));
}
const levels=[['root'],['first','branch','idle'],Array.from({length:250},(_,i)=>'t'+i)];
const nodes=new Map(levels.flat().map(t=>[t,{t,querying:t==='t1'}]));
const parent=new Map([['first','root'],['branch','root'],['idle','root'],...levels[2].map(t=>[t,'branch'])]);
const state={nodes,parent,path:new Set(['root','first']),levels};
assert.deepEqual(visibleLayers(state,'t2',true),[['root'],['first','branch'],['t1','t2']]);
assert.deepEqual(visibleLayers(state,'t2',false),levels);
const esc=x=>x;
const mapState={...state,links:[...parent],first:'first'},selected='root',view={spot:'root',zoom:1,x:0,y:0,full:true};
for(const [d,level] of levels.entries())for(const t of level)Object.assign(nodes.get(t),{d,verdict:[],status:'ready'});
for(const expanded of [false,true]){
 view.expanded=expanded;paintMap();
 const body=elements.plane.innerHTML;
 assert.equal((body.match(/data-node=/g)||[]).length,expanded?254:4);
 assert.equal(body.includes('data-layer="2"'),!expanded);
 assert(!body.includes('NaN'));
 for(const m of body.matchAll(/height:(\d+)px/g))assert(+m[1]>=75);
}
// A tall and wide graph must fit without losing nodes or cropping the last row.
function checkFrame(){
 const {clientWidth:w,clientHeight:h}=elements.network;
 assert(view.width<=w+.01 && view.height<=h+.01);
 assert(view.x>=0 && view.y>=0);
 assert(view.x+view.width<=w+.01 && view.y+view.height<=h+.01);
 const boxes=[...elements.plane.innerHTML.matchAll(/data-node="[^"]+" style="left:([\d.]+)px;top:([\d.]+)px;width:([\d.]+)px;height:([\d.]+)px/g)];
 assert.equal(boxes.length,nodes.size);
 for(const [,x,y,width,height] of boxes){
  assert((+x + +width)*view.scale+view.x<=w+.01);
  assert((+y + +height)*view.scale+view.y<=h+.01)
 }
}
function nodeInfo(){}
view.expanded=false;paintMap();elements.density.onclick();
assert(view.expanded);assert(view.zoom<1);checkFrame();
zoomMap(1/1.5);checkFrame();
zoomMap(0);checkFrame();
zoomMap(1.5);assert(view.height>elements.network.clientHeight);
zoomMap(1/1.5);checkFrame();
for(const [clientWidth,clientHeight] of [[390,310],[1670,820],[1320,402]]){
 Object.assign(elements.network,{clientWidth,clientHeight});
 paintMap();checkFrame()
}
focusNode('t249',true);
assert(view.height>elements.network.clientHeight);
assert(nodes.get('t249').y*view.scale+view.y<elements.network.clientHeight);
for(let i=0;i<20;i++)zoomMap(1/1.5);
checkFrame();
zoomMap(0);checkFrame();
elements.density.onclick();assert(!view.expanded);

// The table graph also contains a shortcut, a cycle and an unrelated input.
const targetName=r=>r.table+'.'+r.field,roleTerms={sum:'SUM 聚合',projection:'计划透传'},verdicts={equal:'一致'};
{
 const a={table:'app.users',field:'balance',row:'13'},b={table:'dm.users',field:'balance',row:'130'};
 const status=new Map([['app.users','active'],['dm.users','waiting'],['dm.users_archive','done']]);
 const lookup=(query,filter='')=>mindLookup({query,filter,status,roots:new Set([a.table,b.table]),traces:[b,a]});
 assert.deepEqual(lookup(' #13 ').fields,[a]);
 assert.deepEqual(lookup('13').fields,[a]);
 assert.deepEqual(lookup('Balance').fields,[a,b]);
 assert.deepEqual(lookup('Balance','waiting').fields,[b]);
 assert.deepEqual(lookup('dm.users.balance').fields,[b]);
 assert.deepEqual(lookup('users','target').tables,['app.users','dm.users']);
 assert.equal(lookup('dm.users').tables[0],'dm.users');
 assert.equal(lookup('none').matches.size,0);
 assert.equal(mindOrigin({group:{}}),'层内列表');
 assert.equal(mindOrigin({filter:'waiting'}),'筛选结果');
}
{
 const edges=[['src','x'],['src','y'],['x','out'],['y','out'],['src','unrelated'],['out','x']];
 const roots=new Set(['out','unrelated']);
 const model=mindModel(edges,['disconnected'],roots,'');
 const r={first:'src',origin:'src.a',table:'out',field:'b',extent:'registered'};
 const sample={...r,sampleProof:{route:['out.b','y.a','src.a']}};
 const mapped={...r,extent:'selection',fieldEdges:[['src.a','x.a'],['x.a','out.b']]};
 const first=mindFirstPaths(model,[r,sample,mapped,{...r,extent:'partition'}]);
 assert.equal(first.origins.size,1);
 assert.equal(first.origins.get('src').length,3);
 assert.deepEqual(first.paths.map(p=>p.direct),[true,true,false]);
 assert.deepEqual(new Set(first.paths[0].edges),new Set([edges[1],edges[3]]));
 assert.deepEqual(new Set(first.paths[1].edges),new Set([edges[0],edges[2]]));
 assert.equal(first.paths[2].edges.length,4);
 const curves=new Map(edges.map((e,i)=>[e,'M'+i]));
 const wires=mindFirstWires(first.paths,curves);
 assert.equal(wires.split('M').length-1,4);
 assert(!wires.includes('M4')&&!wires.includes('M5'));
 assert.equal(mindFirstWires(first.paths,curves,'unrelated'),'');
 assert(mindRole({model,roots,first},'src').includes('mindFirst'));
 assert.deepEqual(mindLookup({status:model.depth,filter:'first',first}).tables,['src']);
 const extra=mindFirstPaths(model,[r,{...r,history:true},{...sample,receiptGaps:1},
  {...sample,decision:'conflict'},{...sample,targetIssue:'field'}]);
 assert.equal(extra.origins.size,0);
 assert.deepEqual(extra.registered,new Set(['src']));
 assert.equal(extra.paths.length,0);
 assert.equal(extra.all.get('src').length,5);
 assert(mindRole({model,roots,first:extra},'src').includes('mindRegistered'));
 assert.deepEqual(mindLookup({status:model.depth,filter:'registered',first:extra}).tables,['src']);
 const branched=mindModel([['db.src','db.out'],['db.y','db.out']],[],new Set(['db.out']),'');
 const redone=mindFirstPaths(branched,[{table:'db.out',field:'b',first:'db.src',origin:'db.src.a',
  ruleReplay:{matched:true},otherOrigins:['db.y.a']},{table:'db.out',first:'db.out',ruleReplay:{matched:false}}]);
 assert.deepEqual(redone.replayed,new Set(['db.src','db.y']));
 assert.deepEqual(mindLookup({status:branched.depth,filter:'origins',first:redone}).tables.sort(),['db.out','db.src','db.y']);
 const split=mindFirstPaths(branched,[{table:'db.out',field:'b',first:'db.src',sampleProof:{},otherOrigins:['db.y.a']}]);
 assert.deepEqual(split.registered,new Set(['db.y']));
 assert.equal(split.paths.length,1);
 const mixed=mindFirstPaths(branched,[{table:'db.out',field:'b',first:'db.src',sampleProof:{},ruleReplay:{matched:true},otherOrigins:['db.y.a']}]);
 assert.deepEqual(mixed.replayed,new Set(['db.y']));
 assert.equal(originLabel(mixed.all.get('db.src')[0]),'样本首差');
 assert.equal(originLabel({replayIssue:'unbound'}),'双端回执待核');
 assert.deepEqual(mindLookup({status:branched.depth,filter:'ruleMatch',first:redone}).tables,['db.src','db.y']);
 assert.deepEqual(mindLookup({status:branched.depth,filter:'first',first:redone}).tables,[]);
 assert(mindRole({model:branched,roots,first:redone},'db.src').includes('mindReplayed'));
 const self=mindFirstPaths(model,[{...mapped,first:'out'},{...mapped,first:'disconnected',origin:'disconnected.a'}]);
 assert.equal(self.origins.size,2);
 assert.equal(self.paths.length,0);
 assert(mindRole({model,roots,first:self},'out').includes('mindTarget'));
 assert(mindRole({model,roots,first:self},'out').includes('mindFirst'));
}
const traceRow={table:'root',field:'amount',fieldEdges:[
 ['branch.total','root.amount',[['plan','sum']]],
 ['t1.price','branch.total',[['plan','projection']]],
 ['t1.tax','branch.total',[['plan','projection']]],
 ['t1.sibling','idle.other',[]],
 ['root.amount','t1.price',[]]
],checks:[['branch','total','equal']],sampleProof:{route:['root.amount','idle.probe']},
 reference:{steps:[{source:'first.ref'}]}};
const sample={...mapState,trace:traceRow,shown:new Set(nodes.keys()),
 links:[...parent,['t1','root'],['root','t1']],parent:new Map([...parent,['t1','root']])};
const path=hoverRoute(sample,'t1'),fields=hoverFields(traceRow,path);
assert.deepEqual(path,['root','branch','t1']);
assert.deepEqual([...fields.get('t1').keys()],['price','tax']);
assert.equal(fields.get('branch').get('total'),'SUM 聚合');
assert.deepEqual(hoverRoute(sample,'root'),['root']);
assert.equal(hoverFields(traceRow,['root','idle']).get('idle').get('probe'),'样本路径');
assert.equal(hoverFields(traceRow,['root','first']).get('first').get('ref'),'参考计划');
assert.equal(hoverFields(traceRow,['root','t2']).get('t2').size,0);
sample.shown.delete('branch');
assert.deepEqual(hoverRoute(sample,'t1'),['root','t1']);
assert(!hoverFields(traceRow,['root','t1']).get('t1').has('price'));

// Shared inputs, a shortcut and a cycle must not suppress the second branch.
const fork={links:[['x','a'],['x','b'],['a','root'],['b','root'],['a','b'],['b','a'],
 ['in1','x'],['in2','x'],['in2','x'],['x','x'],['other','root']],shown:new Set(['root','a','b','x','in1','other'])};
assert.deepEqual(hoverBranches(fork,'root','x'),{inputs:new Set(['in1','in2']),trail:new Set(['x','a','b','root'])});
assert.deepEqual(hoverBranches(fork,'root','root').trail,new Set(['root']));
fork.shown.delete('a');
assert.deepEqual(hoverBranches(fork,'root','x').trail,new Set(['x','b','root']));
// Hover changes only presentation. Keep fields scoped to the preferred path.
const element=(dataset={})=>({dataset,style:{},children:[],hidden:true,offsetWidth:240,offsetHeight:72,
 classList:{all:new Set(),add(...keys){keys.forEach(k=>this.all.add(k))},remove(...keys){keys.forEach(k=>this.all.delete(k))},contains(c){return this.all.has(c)}},
 getBoundingClientRect(){throw Error("Hover should never measure or reposition a popup over the graph")},
 append(el){this.children.push(el)},replaceChildren(){this.children=[];this.innerHTML=''}});
document.createElement=()=>element();
Object.assign(elements,{plane:element(),routeTip:element(),routeDetail:element(),routeInputs:element(),tip:element(),pathCaptions:element()});
elements.network.getBoundingClientRect=elements.plane.getBoundingClientRect;
const buttons=['root','branch','first','t1','t2'].map(node=>element({node}));
const hoverLinks=[...sample.links.slice(0,-1),['first','t1'],['t2','t1']];
const lines=hoverLinks.map(([up,down])=>element({up,down}));
elements.plane.querySelectorAll=q=>q==='[data-up]'?lines:q==='[data-node]'?buttons:[...lines,...buttons].filter(onPath);
const onPath=el=>el.classList.contains('onPath');
Object.assign(mapState,{trace:traceRow,links:hoverLinks,shown:new Set(nodes.keys())});
const saved=JSON.stringify(view);
previewRoute(buttons[3]);
assert(elements.plane.classList.contains('inspecting'));
const direct=el=>el.classList.contains('directInput');
assert.deepEqual(buttons.filter(direct).map(b=>b.dataset.node),['first','t2']);
assert.deepEqual(lines.filter(direct).map(l=>l.dataset.up),['first','t2']);
assert.deepEqual(lines.filter(onPath).map(l=>l.dataset.up),['branch','t1','t1','first','t2']);
assert.deepEqual(lines.filter(l=>l.classList.contains('alternate')).map(l=>l.dataset.down),['root']);
assert.match(elements.routeInputs.innerHTML,/first.*t2/);
assert.match(elements.routeDetail.innerHTML,/直接上游 2/);
assert(!elements.routeDetail.innerHTML.includes('first.ref'));
assert.equal(elements.pathCaptions.children.length,2);
assert.match(elements.pathCaptions.children[0].innerHTML,/root.*amount/);
assert.match(elements.pathCaptions.children[1].innerHTML,/branch.*total/);
assert.match(elements.routeDetail.innerHTML,/price.*tax/);
assert.match(elements.routeDetail.innerHTML,/目标字段　amount/);
assert.deepEqual(elements.routeTip.style,{});
assert(!elements.routeTip.hidden);
previewRoute(buttons[4]);
assert(buttons[3].classList.contains('alternate')); // t2 also feeds t1
assert(!onPath(buttons[2]));
assert(![...buttons,...lines].some(direct));
assert.equal(elements.routeInputs.innerHTML,'');
assert.match(elements.routeDetail.innerHTML,/暂无字段映射/);
assert(!elements.routeDetail.innerHTML.includes("price"));
clearPreview();
assert(!elements.plane.classList.contains('inspecting'));
assert(![...buttons,...lines].some(onPath));
assert.equal(elements.routeDetail.innerHTML,"");
assert(elements.routeTip.hidden);
assert.equal(elements.pathCaptions.children.length,0);
assert.equal(JSON.stringify(view),saved);
// The key must describe the rendered subset, and toggling it cannot move the camera.
const keys=elements.mapKeys={querySelector:()=>null};
for(const el of [...buttons,elements.plane])el.classList.toggle=(k,on)=>on?el.classList.add(k):el.classList.remove(k);
nodes.get('root').tone='different';
nodes.get('first').tone='first';
nodes.get('branch').tone='read';
nodes.get('branch').sampleLabel='样本逐侧吻合';
nodes.get('t1').motion='inflight';
nodes.get('t2').status='仅计划依赖';
mapState.shown=new Set(['root','first','branch','t1','t2']);
mapKeys();
assert.match(keys.innerHTML,/样本首差 <b>1/);
mapState.trace={extent:'registered'};
mapKeys();
assert.match(keys.innerHTML,/登记首差 <b>1/);
assert.match(keys.innerHTML,/执行中 <b>1/);
assert.match(keys.innerHTML,/样本吻合 <b>1/);
assert.match(keys.innerHTML,/仅依赖 <b>1/);
assert.equal([...keys.innerHTML.matchAll(/<b>(\d+)<\/b>/g)].reduce((s,m)=>s+Number(m[1]),0),5);
const pick=highlight=>keys.onclick({target:{closest:()=>({dataset:{highlight}})}});
pick('first');
assert.equal(view.match,'first');
assert.deepEqual(buttons.filter(b=>b.classList.contains('matchesStatus')).map(b=>b.dataset.node),['first']);
assert(elements.plane.classList.contains('filtering'));
pick('first');
assert.equal(view.match,undefined);
assert(!elements.plane.classList.contains('filtering'));
assert.equal(view.zoom,JSON.parse(saved).zoom);
pick('inflight');
mapState.shown.delete('t1');
mapKeys();
assert(!keys.innerHTML.includes('执行中'));
assert(!elements.plane.classList.contains('filtering'));
// The overlay avoids a selected dot without changing the canvas dimensions.
const sides=new Set();
elements.mindPanel={hidden:false,offsetWidth:300,offsetHeight:200,
 classList:{toggle:(k,on)=>on?sides.add(k):sides.delete(k)}};
elements.mindBody={getBoundingClientRect:()=>({right:1100,bottom:650})};
const mind={pin:'selected',dots:new Map([['selected',{getBoundingClientRect:()=>({right:1080,bottom:590})}]])};
positionMindPanel();
assert.deepEqual(sides,new Set(['left','top']));
mind.dots.set('selected',{getBoundingClientRect:()=>({right:80,bottom:150})});
positionMindPanel();
assert.equal(sides.size,0);
{
 elements.mindCanvas={scrollLeft:180,scrollTop:90};
 elements.mindPanel.scrollTop=110;
 Object.assign(mind,{pin:'',section:'',filter:'waiting',scale:1.4,root:'',stack:[]});
 mindSelect('app.users');
 assert.equal(mindOrigin(mind),'表详情');
 mind.section='down';elements.mindPanel.scrollTop=60;
 mindSelect('dm.users');
 assert.equal(mind.pin,'dm.users');
 elements.mindCanvas.scrollLeft=15;
 mindBack();
 assert.deepEqual([mind.pin,mind.section,elements.mindPanel.scrollTop],['app.users','down',60]);
 mindBack();
 assert.deepEqual([mind.pin,mind.filter,elements.mindPanel.scrollTop],['','waiting',110]);
 assert.equal(elements.mindCanvas.scrollLeft,180);
 assert.equal(mind.scale,1.4);
}
function mindUpdate(){}
function mindBoard(){}
// Group by actual table. A shared query is one request, even with two field owners.
const openJob=j=>!['done','failed'].includes(j.state),jobStatus=j=>j.state;
const stageNames={active:'执行',waiting:'排队'};
const one={row:1,table:'both',field:'amount'},two={row:2,table:'other',field:'revenue'};
const shared={tables:['both','both','second'],state:'waiting'},unbound={tables:['both'],state:'active',attempts:[]};
const rows=[{tables:['waiting'],state:'waiting'},shared,unbound,{tables:[],state:'active'},
 {tables:['finished'],state:'done'}, {tables:['failed'],state:'failed'}];
const jobOwners=new Map([[shared,[one,two]]]);
shared.readColumns={both:['amount','units'],second:['region']};
unbound.readColumns={both:['cost','units']};
const firstPreview=mindWork('both');
assert.match(firstPreview,/读取.*cost.*units.*待追溯.*amount.*revenue/);
assert.equal(firstPreview.split('units').length,2);
assert(!firstPreview.includes('region'));
assert(!liveColumns('second',[shared]).includes('cost'));
assert.match(liveColumns('both',[unbound]),/读取.*cost/);
assert(!liveColumns('both',[unbound]).includes('追溯'));
shared.state='active';
assert.match(liveColumns('both',[shared]),/追溯.*amount.*revenue.*读取.*units/);
shared.state='waiting';
assert.match(firstPreview,/data-unbound="both">未关联 1 条/);
assert.match(firstPreview,/data-jobs="both">未结束请求 2 条/);
assert(!mindWork('second').includes('data-unbound'));
assert.equal(mindWork('finished'),'');
assert.equal(mindWork('failed'),'');
unbound.state='done';
assert(!mindWork('both').includes('data-unbound'));
assert.match(mindWork('both'),/未结束请求 1 条/);
const label=ledgerStatus({ledger:true,sampleProof:{},decision:'registered',fieldEdges:[],checks:[]});
assert.match(label,/样本首差/);
assert.doesNotMatch(label,/登记首差/);
""",text=True,check=True)
