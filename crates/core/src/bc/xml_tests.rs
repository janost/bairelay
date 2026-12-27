use super::xml::*;

/// (block, whether the fields hold the values of their elements)
type Block = (&'static str, fn(&BcXml) -> bool);

const BLOCKS: &[Block] = &[
	(
		r#"<Encryption version="1.1"><type>md5</type><nonce>9E6D1FCB9E69846D</nonce>
		<authTypeList><authType>password</authType><authType>sigV3</authType></authTypeList>
		<sigVer>v3</sigVer><ECDHE><publicKeyAlgo>X25519</publicKeyAlgo><publicKey>cVDyUYZvGuKK</publicKey>
		<publicKeySign>KO0nVOr9ux0</publicKeySign><iterations>1000</iterations></ECDHE></Encryption>"#,
		|x| {
			let e = x.encryption.as_ref().unwrap();
			let ecdhe = e.ecdhe.as_ref().unwrap();
			(e.type_.as_str(), e.nonce.as_str()) == ("md5", "9E6D1FCB9E69846D")
				&& e.auth_type_list.as_ref().unwrap().auth_type == ["password", "sigV3"]
				&& e.sig_ver.as_deref() == Some("v3")
				&& ecdhe.public_key_algo == "X25519"
				&& ecdhe.public_key == "cVDyUYZvGuKK"
				&& ecdhe.public_key_sign == "KO0nVOr9ux0"
				&& ecdhe.iterations == 1000
		},
	),
	(
		r#"<DeviceInfo version="1.1"><type>smart_bell</type><resolution>
		<resolutionName>2560*1920</resolutionName><width>2560</width><height>1920</height>
		</resolution></DeviceInfo>"#,
		|x| {
			let d = x.device_info.as_ref().unwrap();
			d.device_type.as_deref() == Some("smart_bell")
				&& matches!(
					d.resolution,
					Some(Resolution {
						width: 2560,
						height: 1920,
						..
					})
				)
		},
	),
	(
		r#"<VersionInfo><name>Argus</name><type>Argus3</type><serialNumber>ABCD12345678</serialNumber>
		<buildDay>build 25111355</buildDay><hardwareVersion>IPC_585SD5</hardwareVersion>
		<cfgVersion>v3.0.0.0</cfgVersion><firmwareVersion>v3.0.0.5649_25111355</firmwareVersion>
		<detail>IPC_58516M110000000100000</detail></VersionInfo>"#,
		|x| {
			let v = x.version_info.as_ref().unwrap();
			v.name == "Argus"
				&& v.model.as_deref() == Some("Argus3")
				&& v.firmwareVersion == "v3.0.0.5649_25111355"
		},
	),
	(
		r#"<Preview version="1.1"><channelId>1</channelId><handle>256</handle>
		<streamType>subStream</streamType></Preview>"#,
		|x| {
			let p = x.preview.as_ref().unwrap();
			(p.channel_id, p.handle, p.stream_type.as_deref()) == (1, 256, Some("subStream"))
		},
	),
	(
		r#"<SystemGeneral version="1.1"><timeZone>-25200</timeZone><year>2026</year><month>4</month>
		<day>23</day><hour>14</hour><minute>30</minute><second>15</second><osdFormat>DMY</osdFormat>
		<timeFormat>0</timeFormat><language>English</language><deviceName>FrontYard</deviceName>
		<loginLock>1</loginLock><lockTime>300</lockTime><allowedTimes>5</allowedTimes>
		<deviceId>0</deviceId></SystemGeneral>"#,
		|x| {
			let general = x.system_general.as_ref().unwrap();
			general.text("deviceName") == Some("FrontYard")
		},
	),
	(
		r#"<Dst version="1.1"><enable>1</enable><offset>1</offset><startMonth>3</startMonth>
		<startWeekIndex>5</startWeekIndex><startWeekday>Sunday</startWeekday><startHour>2</startHour>
		<startMinute>10</startMinute><startSecond>20</startSecond><endMonth>10</endMonth>
		<endWeekIndex>4</endWeekIndex><endWeekday>Monday</endWeekday><endHour>3</endHour>
		<endMinute>30</endMinute><endSecond>40</endSecond></Dst>"#,
		|x| {
			let d = x.dst.as_ref().unwrap();
			(d.enable, d.offset) == (Some(1), Some(1))
				&& (d.start_month, d.start_week_index, d.start_hour) == (Some(3), Some(5), Some(2))
				&& (d.start_weekday.as_deref(), d.end_weekday.as_deref())
					== (Some("Sunday"), Some("Monday"))
				&& (d.end_month, d.end_week_index, d.end_hour) == (Some(10), Some(4), Some(3))
		},
	),
	(
		r#"<LedState version="1.1"><channelId>0</channelId><ledVersion>2</ledVersion>
		<state>auto</state><lightState>open</lightState></LedState>"#,
		|x| {
			let leds: LedState = x.led_state.as_ref().unwrap().read().unwrap();
			(leds.state.as_str(), leds.light_state.as_str()) == ("auto", "open")
		},
	),
	(
		r#"<HaCfg version="1.1"><enable>1</enable><url>http://192.0.2.10:8080/hook/cam1</url>
		<verify_cert>0</verify_cert></HaCfg>"#,
		|x| {
			let h = x.ha_cfg.as_ref().unwrap();
			(h.enable, h.verify_cert) == (1, 0) && h.url == "http://192.0.2.10:8080/hook/cam1"
		},
	),
	(
		r#"<TalkConfig version="1.1"><channelId>0</channelId><duplex>FDX</duplex>
		<audioStreamMode>followVideoStream</audioStreamMode><audioConfig><audioType>adpcm</audioType>
		<sampleRate>16000</sampleRate><samplePrecision>16</samplePrecision>
		<lengthPerEncoder>512</lengthPerEncoder><soundTrack>mono</soundTrack></audioConfig></TalkConfig>"#,
		|x| {
			let t = x.talk_config.as_ref().unwrap();
			let audio = &t.audio_config;
			(t.duplex.as_str(), audio.audio_type.as_str()) == ("FDX", "adpcm")
				&& (audio.sample_rate, audio.length_per_encoder) == (16000, 512)
		},
	),
	(
		r#"<TalkAbility version="1.1"><duplexList><duplex>FDX</duplex></duplexList><audioStreamModeList>
		<audioStreamMode>followVideoStream</audioStreamMode><audioStreamMode>mixAudioStream</audioStreamMode>
		</audioStreamModeList><audioConfigList><audioConfig><audioType>adpcm</audioType>
		<sampleRate>16000</sampleRate><samplePrecision>16</samplePrecision>
		<lengthPerEncoder>512</lengthPerEncoder><soundTrack>mono</soundTrack></audioConfig>
		</audioConfigList></TalkAbility>"#,
		|x| {
			let t = x.talk_ability.as_ref().unwrap();
			t.duplex_list[0].duplex == ["FDX"]
				&& t.audio_stream_mode_list[0].audio_stream_mode
					== ["followVideoStream", "mixAudioStream"]
				&& t.audio_config_list[0].audio_config[0].sample_rate == 16000
		},
	),
	(
		// Older firmware
		r#"<rfAlarmCfg version="1.1"><rfID>0</rfID><enable>1</enable><sensitivity>50</sensitivity>
		<reduceFalseAlarm>1</reduceFalseAlarm><timeBlockList><timeBlock><enable>1</enable>
		<weekDay>Monday</weekDay><beginHour>0</beginHour><endHour>23</endHour></timeBlock></timeBlockList>
		<alarmHandle><item><channel>0</channel><handleType>email</handleType></item></alarmHandle>
		</rfAlarmCfg>"#,
		|x| {
			let pir: RfAlarmCfg = x.rf_alarm_cfg.as_ref().unwrap().read().unwrap();
			(pir.enable, pir.rf_id, pir.sensitivity) == (1, Some(0), Some(50))
				&& pir.time_block_list.is_some()
				&& pir.alarm_handle.is_some()
		},
	),
	(
		// From a battery camera with newer firmware
		r#"<rfAlarmCfg version="1.1"><enable>1</enable><sensiValue>11</sensiValue>
		<reduceFalseAlarm>0</reduceFalseAlarm><interval>0</interval><maxAlarmTime>6320216</maxAlarmTime>
		<intervalUseRange>1</intervalUseRange><intervalSecMin>5</intervalSecMin>
		<intervalSecMax>120</intervalSecMax></rfAlarmCfg>"#,
		|x| {
			let pir: RfAlarmCfg = x.rf_alarm_cfg.as_ref().unwrap().read().unwrap();
			(pir.enable, pir.rf_id, pir.sensitivity) == (1, None, None)
				&& (pir.sensiValue, pir.reduceFalseAlarm) == (Some(11), Some(0))
				&& (pir.interval, pir.maxAlarmTime) == (Some(0), Some(6320216))
				&& (pir.intervalSecMin, pir.intervalSecMax) == (Some(5), Some(120))
		},
	),
	(
		r#"<AlarmEventList version="1.1"><AlarmEvent version="1.1"><channelId>0</channelId>
		<status>MD</status><AItype>people</AItype><recording>1</recording>
		<timeStamp>1710000000</timeStamp></AlarmEvent></AlarmEventList>"#,
		|x| {
			let e = &x.alarm_event_list.as_ref().unwrap().alarm_events[0];
			(e.status.as_str(), e.ai_type.as_deref()) == ("MD", Some("people"))
		},
	),
	(
		r#"<PtzControl version="1.1"><channelId>0</channelId><speed>32</speed><command>left</command>
		</PtzControl>"#,
		|x| {
			let p = x.ptz_control.as_ref().unwrap();
			(p.speed, p.command.as_str()) == (32.0, "left")
		},
	),
	(
		r#"<PtzPreset version="1.1"><channelId>0</channelId><presetList>
		<preset><id>1</id><name>Home</name><command>toPos</command></preset>
		<preset><id>2</id><name>Front Door</name><command>setPos</command></preset>
		</presetList></PtzPreset>"#,
		|x| {
			let presets = &x.ptz_preset.as_ref().unwrap().preset_list.preset;
			presets.len() == 2
				&& (presets[1].id, presets[1].name.as_deref()) == (2, Some("Front Door"))
				&& presets[1].command == "setPos"
		},
	),
	(
		r#"<PtzZoomFocus version="1.1"><channelId>0</channelId>
		<zoom><maxPos>4000</maxPos><minPos>1000</minPos><curPos>2500</curPos></zoom>
		<focus><maxPos>300</maxPos><minPos>100</minPos><curPos>200</curPos></focus></PtzZoomFocus>"#,
		|x| {
			let p = x.ptz_zoom_focus.as_ref().unwrap();
			(p.zoom.max_pos, p.zoom.min_pos, p.focus.cur_pos) == (4000, 1000, 200)
		},
	),
	(
		r#"<StartZoomFocus version="1.1"><channelId>0</channelId><command>zoomPos</command>
		<movePos>2994</movePos></StartZoomFocus>"#,
		|x| {
			let s = x.start_zoom_focus.as_ref().unwrap();
			(s.command.as_str(), s.move_pos) == ("zoomPos", 2994)
		},
	),
	(
		r#"<FloodlightManual version="1.1"><channelId>0</channelId><status>1</status>
		<duration>300</duration></FloodlightManual>"#,
		|x| {
			let f = x.floodlight_manual.as_ref().unwrap();
			(f.status, f.duration) == (1, 300)
		},
	),
	(
		r#"<FloodlightStatusList version="1.1"><FloodlightStatus><channel>0</channel><status>1</status>
		</FloodlightStatus></FloodlightStatusList>"#,
		|x| {
			let f = &x
				.floodlight_status_list
				.as_ref()
				.unwrap()
				.floodlight_status_list[0];
			(f.channel_id, f.status) == (0, 1)
		},
	),
	(
		r#"<FloodlightTask version="1.1"><channel>0</channel><alarmMode>1</alarmMode><enable>1</enable>
		<lastAlarmMode>2</lastAlarmMode><preview_auto>0</preview_auto><duration>300</duration>
		<brightness_cur>50</brightness_cur><brightness_max>100</brightness_max>
		<brightness_min>1</brightness_min><schedule><startHour>18</startHour><startMin>0</startMin>
		<endHour>6</endHour><endMin>0</endMin></schedule><lightSensThreshold><min>1000</min><max>2300</max>
		<lightCur>1000</lightCur><darkCur>1900</darkCur><lightDef>1000</lightDef><darkDef>1900</darkDef>
		</lightSensThreshold><FloodlightScheduleList><maxNum>32</maxNum></FloodlightScheduleList>
		<nightLongViewMultiBrightness><enable>0</enable><alarmBrightness><min>1</min><max>100</max>
		<cur>100</cur><def>100</def></alarmBrightness><alarmDelay><min>5</min><max>600</max><cur>10</cur>
		<def>10</def></alarmDelay></nightLongViewMultiBrightness><detectType>none</detectType>
		</FloodlightTask>"#,
		|x| {
			let tasks = x.floodlight_task.as_ref().unwrap();
			(tasks.text("enable"), tasks.text("duration")) == (Some("1"), Some("300"))
		},
	),
	(
		r#"<BatteryList version="1.1"><BatteryInfo><channelId>0</channelId>
		<chargeStatus>charging</chargeStatus><adapterStatus>solarPanel</adapterStatus>
		<voltage>4150</voltage><current>-250</current><temperature>25</temperature>
		<batteryPercent>87</batteryPercent><lowPower>0</lowPower><batteryVersion>2</batteryVersion>
		</BatteryInfo></BatteryList>"#,
		|x| battery_is_right(&x.battery_list.as_ref().unwrap().battery_info[0]),
	),
	(
		r#"<BatteryInfo><channelId>0</channelId><chargeStatus>charging</chargeStatus>
		<adapterStatus>solarPanel</adapterStatus><voltage>4150</voltage><current>-250</current>
		<temperature>25</temperature><batteryPercent>87</batteryPercent><lowPower>0</lowPower>
		<batteryVersion>2</batteryVersion></BatteryInfo>"#,
		|x| battery_is_right(x.battery_info.as_ref().unwrap()),
	),
	(
		r#"<AbilityInfo><userName>admin</userName><system><subModule>
		<abilityValue>general_rw, norm_rw, version_ro</abilityValue></subModule></system><PTZ><subModule>
		<channelId>0</channelId><abilityValue>control_rw</abilityValue></subModule></PTZ>
		<network><subModule><abilityValue>port_rw</abilityValue></subModule></network>
		<alarm><subModule><abilityValue>motion_rw</abilityValue></subModule></alarm>
		<image><subModule><abilityValue>ledState_rw</abilityValue></subModule></image>
		<video><subModule><abilityValue>snap_rw</abilityValue></subModule></video>
		<security><subModule><abilityValue>user_rw</abilityValue></subModule></security>
		<replay><subModule><abilityValue>playback_ro</abilityValue></subModule></replay>
		<IO><subModule><abilityValue>rf_rw</abilityValue></subModule></IO>
		<streaming><subModule><abilityValue>preview_rw</abilityValue></subModule></streaming>
		</AbilityInfo>"#,
		|x| {
			let a = x.ability_info.as_ref().unwrap();
			let system = &a.system.as_ref().unwrap().sub_module[0];
			let ptz = &a.ptz.as_ref().unwrap().sub_module[0];
			a.username == "admin"
				&& system.ability_value == "general_rw, norm_rw, version_ro"
				&& (ptz.channel_id, ptz.ability_value.as_str()) == (Some(0), "control_rw")
		},
	),
	("<LinkType><type>LAN</type></LinkType>", |x| {
		x.link_type.as_ref().unwrap().link_type == "LAN"
	}),
	(
		r#"<Snap version="1.1"><channelId>0</channelId><logicChannel>0</logicChannel>
		<time>1710000000</time><fullFrame>0</fullFrame><streamType>main</streamType>
		<fileName>01_20260423140240.jpg</fileName><pictureSize>204800</pictureSize></Snap>"#,
		|x| {
			let s = x.snap.as_ref().unwrap();
			(s.file_name.as_deref(), s.picture_size)
				== (Some("01_20260423140240.jpg"), Some(204800))
		},
	),
	(
		r#"<Uid version="1.1"><uid>ABCDEF0123456789</uid></Uid>"#,
		|x| x.uid.as_ref().unwrap().uid == "ABCDEF0123456789",
	),
	(
		r#"<audioPlayInfo><channelId>0</channelId><playMode>0</playMode><playDuration>0</playDuration>
		<playTimes>2</playTimes><onOff>1</onOff></audioPlayInfo>"#,
		|x| {
			let a = x.audio_play_info.as_ref().unwrap();
			(a.play_times, a.on_off) == (2, 1)
		},
	),
	(
		r#"<ServerPort version="1.1"><serverPort>9000</serverPort><enable>1</enable></ServerPort>
		<HttpPort version="1.1"><httpPort>80</httpPort><enable>1</enable></HttpPort>
		<HttpsPort version="1.1"><httpsPort>443</httpsPort><enable>0</enable></HttpsPort>
		<RtspPort version="1.1"><rtspPort>554</rtspPort><enable>1</enable></RtspPort>
		<RtmpPort version="1.1"><rtmpPort>1935</rtmpPort><enable>0</enable></RtmpPort>
		<OnvifPort version="1.1"><onvifPort>8000</onvifPort><enable>1</enable></OnvifPort>"#,
		|x| {
			let enabled = |port: &Option<Settings>| {
				let enable = port.as_ref().unwrap().text("enable");
				enable == Some("1")
			};
			enabled(&x.server_port)
				&& enabled(&x.http_port)
				&& !enabled(&x.https_port)
				&& enabled(&x.rtsp_port)
				&& !enabled(&x.rtmp_port)
				&& enabled(&x.onvif_port)
		},
	),
	(
		r#"<UserList version="1.1"><User><userName>admin</userName><userId>0</userId>
		<userLevel>1</userLevel><loginState>1</loginState><userSetState>none</userSetState></User>
		</UserList>"#,
		|x| {
			let u = &x.user_list.as_ref().unwrap().user_list.as_ref().unwrap()[0];
			(u.user_name.as_str(), u.user_id, u.user_level) == ("admin", Some(0), 1)
				&& (u.login_state, u.user_set_state.as_str()) == (Some(1), "none")
		},
	),
	(
		r#"<Support version="1.1"><IOInputPortNum>0</IOInputPortNum><IOOutputPortNum>0</IOOutputPortNum>
		<diskNum>1</diskNum><channelNum>2</channelNum><audioNum>1</audioNum><ptzMode>pt</ptzMode>
		<audioTalk>1</audioTalk><email>1</email><rtsp>1</rtsp><onvif>1</onvif>
		<largeBattery>1</largeBattery><item><chnID>0</chnID><ptzType>2</ptzType><rfCfg>1</rfCfg>
		<battery>1</battery><ledCtrl>1</ledCtrl><ptzControl>1</ptzControl><ptzPreset>1</ptzPreset>
		<motion>1</motion><snap>1</snap><h264Profile>7</h264Profile></item><item><chnID>1</chnID>
		<battery>0</battery><aitype>1</aitype><doorbellVersion>16</doorbellVersion></item></Support>"#,
		|x| {
			let s = x.support.as_ref().unwrap();
			let (first, second) = (&s.items[0], &s.items[1]);
			(s.channel_num, s.large_battery, s.rtsp) == (Some(2), Some(1), Some(1))
				&& s.ptz_mode.as_deref() == Some("pt")
				&& (first.chn_id, first.ptz_type, first.battery) == (0, Some(2), Some(1))
				&& (first.ptz_preset, first.h264_profile) == (Some(1), Some(7))
				&& (second.chn_id, second.battery, second.ai_type) == (1, Some(0), Some(1))
				&& second.doorbell_version == Some(16)
		},
	),
];

fn battery_is_right(b: &BatteryInfo) -> bool {
	(b.charge_status.as_str(), b.adapter_status.as_str()) == ("charging", "solarPanel")
		&& (b.voltage, b.current, b.temperature) == (4150, -250, Some(25))
		&& b.battery_percent == 87
}

fn body(blocks: &str) -> String {
	format!(r#"<?xml version="1.0" encoding="UTF-8" ?><body>{blocks}</body>"#)
}

/// Each element up to the next tag, sorted: the order inside a block does not matter.
fn elements(xml: &str) -> Vec<String> {
	let tags = xml.split('<').map(|e| e.trim().replace("/>", ">"));
	let mut elements: Vec<_> = tags
		.filter(|e| !e.is_empty() && !e.starts_with(['/', '?']))
		.collect();
	elements.sort();
	elements
}

#[test]
fn bcxml_blocks_round_trip() {
	for (block, is_right) in BLOCKS {
		let xml = body(block);
		let parsed = BcXml::try_parse(xml.as_bytes()).unwrap_or_else(|e| panic!("{e}: {block}"));
		assert!(is_right(&parsed), "{parsed:?}\n{block}");
		let written = String::from_utf8(parsed.serialize(vec![]).expect(block)).expect(block);
		assert_eq!(elements(&written), elements(&xml), "{block}");
	}
}

/// Reads each settings block as the type that its command returns.
fn read_settings(xml: &BcXml) -> Result<(), crate::Error> {
	fn read<T: serde::de::DeserializeOwned>(block: &Option<Settings>) -> Result<(), crate::Error> {
		block.as_ref().map_or(Ok(()), |b| b.read::<T>().map(drop))
	}
	read::<LedState>(&xml.led_state)?;
	read::<RfAlarmCfg>(&xml.rf_alarm_cfg)?;
	read::<ServerPort>(&xml.server_port)?;
	read::<HttpPort>(&xml.http_port)?;
	read::<HttpsPort>(&xml.https_port)?;
	read::<RtspPort>(&xml.rtsp_port)?;
	read::<RtmpPort>(&xml.rtmp_port)?;
	read::<OnvifPort>(&xml.onvif_port)
}

/// Firmwares leave elements out. One that is missing must not cost the rest of the message.
#[test]
fn bcxml_blocks_survive_a_missing_element() {
	for (block, _) in BLOCKS {
		for (start, _) in block.match_indices('<') {
			let tag = &block[start + 1..];
			let name = &tag[..tag.find([' ', '>']).expect(block)];
			// We only send `StartZoomFocus`, so its `command` is required.
			if name.starts_with('/') || (name == "command" && block.starts_with("<StartZoomFocus"))
			{
				continue;
			}
			let close = format!("</{name}>");
			let end = start + block[start..].find(&close).expect(block) + close.len();
			let rest = body(&format!("{}{}", &block[..start], &block[end..]));
			match BcXml::try_parse(rest.as_bytes()) {
				Ok(xml) => read_settings(&xml).expect(&rest),
				Err(e) => panic!("without <{name}>: {e}\n{block}"),
			}
		}
	}
}

#[test]
fn xml_extension_roundtrip_with_every_field() {
	let xml = r#"<?xml version="1.0" encoding="UTF-8" ?><Extension version="1.1">
		<binaryData>1</binaryData><userName>admin</userName><token>system, network</token>
		<channelId>2</channelId><rfId>3</rfId><checkPos>16</checkPos><checkValue>42</checkValue>
		<encryptLen>256</encryptLen></Extension>"#;
	let parsed = Extension::try_parse(xml.as_bytes()).expect("parse");
	let written = String::from_utf8(parsed.serialize(vec![]).expect("write")).expect("UTF-8");
	assert_eq!(elements(&written), elements(xml));
}
