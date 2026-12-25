use suyori_config::DeliveryPolicyConfig;

use super::{ClientProfile, StreamSpec, hdr_compatible, matches_capability};

/// Return a specific policy rejection reason when no permitted transform mode
/// can deliver `stream` to `client` under `policy`, or `None` if direct play,
/// supplemental decode, or at least one permitted transform mode remains viable.
///
/// When `policy.allow_video_transcode` is true, video incompatibilities return
/// `None` so callers can defer to Tier 5 alternatives and check worker support.
pub fn delivery_policy_rejection(
    stream: &StreamSpec,
    client: &ClientProfile,
    policy: &DeliveryPolicyConfig,
) -> Option<String> {
    let container_ok = matches_capability(&client.direct_containers, &stream.container);
    let hdr_ok = hdr_compatible(client, &stream.hdr_profile);
    let height_ok = client.max_height == 0 || stream.height <= client.max_height;
    let depth_exceeded = stream.exceeds_depth(client);
    let channels_exceeded = stream.exceeds_channels(client);
    let video_codec_ok = matches_capability(&client.video_codecs, &stream.video_codec);
    let audio_codec_ok = matches_capability(&client.audio_codecs, &stream.audio_codec);
    let video_ok = video_codec_ok && hdr_ok && height_ok && !depth_exceeded;
    let audio_ok = audio_codec_ok && !channels_exceeded;

    if container_ok && video_ok && audio_ok {
        return None;
    }

    let supp_video_ok = video_ok
        || (matches_capability(&client.supplemental_video_codecs, &stream.video_codec)
            && hdr_ok
            && height_ok);
    let supp_audio_ok =
        audio_ok || matches_capability(&client.supplemental_audio_codecs, &stream.audio_codec);
    if container_ok && supp_video_ok && supp_audio_ok {
        return None;
    }

    let copy_video =
        video_ok || (stream.video_codec.is_empty() && hdr_ok && height_ok && !depth_exceeded);
    let copy_audio = audio_ok || (stream.audio_codec.is_empty() && !channels_exceeded);

    if !copy_video {
        if policy.allow_video_transcode {
            return None;
        }
        let mut reasons = Vec::new();
        if depth_exceeded && let Some(depth) = stream.bit_depth {
            let h264_limit = stream.video_codec.eq_ignore_ascii_case("h264")
                && client.max_h264_bit_depth != 0
                && depth > client.max_h264_bit_depth
                && (client.max_bit_depth == 0 || depth <= client.max_bit_depth);
            if h264_limit {
                reasons.push(format!(
                    "video bit depth {depth} exceeds client h264 limit {}",
                    client.max_h264_bit_depth
                ));
            } else {
                reasons.push(format!(
                    "video bit depth {depth} exceeds client limit {}",
                    client.max_bit_depth
                ));
            }
        }
        if !stream.video_codec.is_empty() && !video_codec_ok {
            reasons.push(format!(
                "video codec {} unsupported by client",
                stream.video_codec
            ));
        }
        if !hdr_ok {
            let hdr = if stream.hdr_profile.is_empty() {
                "unknown"
            } else {
                &stream.hdr_profile
            };
            reasons.push(format!("HDR profile {hdr} unsupported by client"));
        }
        if !height_ok {
            reasons.push(format!(
                "video height {} exceeds client max_height {}",
                stream.height, client.max_height
            ));
        }
        if reasons.is_empty() {
            reasons.push("video track incompatible with client".into());
        }
        return Some(format!(
            "{} (allow_video_transcode=false)",
            reasons.join("; ")
        ));
    }

    if !copy_audio {
        if policy.allow_audio_transcode || policy.allow_video_transcode {
            return None;
        }
        let mut reasons = Vec::new();
        if channels_exceeded && let Some(channels) = stream.audio_channels {
            reasons.push(format!(
                "audio channels {channels} exceed client max_audio_channels {}",
                client.max_audio_channels
            ));
        }
        if !stream.audio_codec.is_empty() && !audio_codec_ok {
            reasons.push(format!(
                "audio codec {} unsupported by client",
                stream.audio_codec
            ));
        }
        if reasons.is_empty() {
            reasons.push("audio track incompatible with client".into());
        }
        return Some(format!(
            "{} (allow_audio_transcode=false, allow_video_transcode=false)",
            reasons.join("; ")
        ));
    }

    if !container_ok
        && !policy.allow_lossless_remux
        && !policy.allow_audio_transcode
        && !policy.allow_video_transcode
    {
        let container = if stream.container.is_empty() {
            "unknown"
        } else {
            &stream.container
        };
        return Some(format!(
            "container {container} unsupported by client (allow_lossless_remux=false, allow_audio_transcode=false, allow_video_transcode=false)"
        ));
    }

    None
}
