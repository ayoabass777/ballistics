const future=new Date();future.setDate(future.getDate()+1);future.setHours(18,0,0,0)
const names=[['Radnicki 1923','FK Crvena Zvezda'],['Tukums','Riga'],['Maritimo','FC Porto'],['FC Augsburg','Bayern München'],['Rangers','Kilmarnock'],['Long home team name for wrapping','Long away team name for wrapping']]
const cards=names.map(([home,away],i)=>({fixture_id:i+1,home,away,league_id:i%2+1,league:i%2?'Virsliga':'Super Liga',country:i%2?'Latvia':'Serbia',kickoff:future.toISOString(),pick:{list:'strength',favourite:away,underdog:home}}))
const pattern={team:cards[0].away,side:'away',event:'win',label:'Won',k:8,n:10,rate:.8,league_rate:.4,league_comparison:'well_above',streak:3,context:'all'}
const view={top_results:[pattern],top_attack_defence:[],also:[],see_all:[{...pattern,event:'clean_sheet',label:'Clean sheet',k:7,rate:.7}]}
const form={attack_rate:1.33,defense_rate:1,attack_rank:3,defense_rank:3,league_size:14}
const pos={rank:2,group_size:14,points:14,group_name:'League',show_group_name:false,ranks_repeat:false}
const match={fixture:{...cards[0],home_team_id:11,away_team_id:12,kickoff_utc:future.toISOString(),home_crest_url:null,away_crest_url:null,run_ds:'2026-10-13',run_finished_at:'2026-10-14T07:00:00Z',standings_updated_at:'2026-10-13T07:00:00Z'},context:{form:{home_team:{home:{...form,attack_rate:1,defense_rate:1.67},away:form,overall:{...form,attack_rate:2}},away_team:{home:form,away:form,overall:{...form,attack_rate:2.5}}},position:{home:{...pos,rank:12,points:2},away:pos,points_gap:12},table:{available:true,groups:[{group_name:'League',rows:[{rank:2,team_id:12,team_name:cards[0].away,games_played:6,goal_diff:8,points:14}]}]},h2h:{meetings:1,tally:{home_wins:0,away_wins:1,draws:0},games:[{fixture_id:100,kickoff_utc:'2026-01-01T18:00:00Z',home:cards[0].home,away:cards[0].away,home_goals:0,away_goals:2}],stats:null}},strength:{state:'big_dog',favourite:cards[0].away,underdog:cards[0].home},patterns:{default_view:'all',all:view,venue:{...view,top_results:[{...pattern,k:4,n:6,context:'away'}]}},goals:{nothing_stands_out:false,rows:[{market:'Over 1.5 goals',probability:.8,league_rate:.7,league_rate_context:'all',league_comparison:'above'}]},discover:{list:'strength'}}
match.context.recent={
  home:[
    {fixture_id:101,kickoff_utc:'2026-12-10T18:00:00Z',league:'Super Liga',venue:'home',opponent:'Partizan',scored:2,conceded:1,result:'W'},
    {fixture_id:102,kickoff_utc:'2026-12-03T18:00:00Z',league:'Super Liga',venue:'away',opponent:'Vojvodina',scored:1,conceded:1,result:'D'},
  ],
  away:[
    {fixture_id:103,kickoff_utc:'2026-12-11T18:00:00Z',league:'Super Liga',venue:'away',opponent:'TSC Bačka Topola',scored:3,conceded:0,result:'W'},
    {fixture_id:104,kickoff_utc:'2026-12-04T18:00:00Z',league:'Super Liga',venue:'home',opponent:'Čukarički',scored:2,conceded:2,result:'D'},
  ],
}
const discover={run_ds:'2026-10-13',run_finished_at:'2026-10-14T07:00:00Z',coverage:'ready',timezone:'UTC',window:{from:new Date().toISOString(),to:future.toISOString()},leagues:[{league_id:1,league:'Super Liga',country:'Serbia'},{league_id:2,league:'Virsliga',country:'Latvia'}],lists:{standouts:cards,strength:cards,goals:cards.map(c=>({...c,pick:{list:'goals',market:'Over 1.5 goals',probability:.8}})),patterns:cards.map(c=>({...c,pick:{list:'patterns',team:c.away,event:'win',context:'all',k:8,n:10}}))}}
module.exports={cards,match,discover}
