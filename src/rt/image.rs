//! A container's image: had before it starts, and changed in the spec of a pod that runs, the one
//! thing of a container that may be (its resources aside). As under kubelet the container is then
//! stopped and started again from the new one, whatever its restartPolicy and with no back-off.
//! The image counts by its name: another name of the same one is another. An init container that
//! is done stays so; one that fails, or that waits for its image, has the new one the next time.
use super::*;

/// Where a container is on its way to another image.
#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum Swap {
    #[default]
    No,
    /// The image is fetched while the container goes on.
    Fetching,
    /// It is being stopped, to start again from it.
    Stopping,
}

/// The image a container was last started from, said by its imageID (`<image>@<digest>`).
pub(super) fn ran(st: &CState) -> Option<&str> {
    st.image_id.rsplit_once('@').map(|(image, _)| image)
}

/// Left beside a container that is stopped for another image, until it starts again: kib may stop
/// too meanwhile, and what it finds ended when it is back was not done.
const MARK: &str = "replaced";

/// Whether a container was stopped for another image, and has not started since.
pub(super) fn marked(cdir: &Path) -> bool {
    cdir.join(MARK).exists()
}

/// It starts again.
pub(super) fn unmark(cdir: &Path) {
    let _ = fs::remove_file(cdir.join(MARK));
}

/// The container `c`, the `i`th of its kind, as its pod is now.
pub(super) fn now(pod: &Value, kind: Kind, i: usize, c: &Value) -> Value {
    pod["spec"][list_of(kind)].get(i).filter(|x| x["name"] == c["name"]).unwrap_or(c).clone()
}

/// Whether the pod still has this image for the `i`th container of a kind.
pub(super) fn still(sb: &Sandbox, kind: Kind, i: usize, image: &str) -> bool {
    // Not in the order they were started, and never changed.
    kind == Kind::Ephemeral || sb.pod()["spec"][list_of(kind)][i]["image"] == image
}

/// `still`, for who asks over and over: the pod is read again once another version of it came.
pub(super) fn stays<'a>(sb: &'a Sandbox, kind: Kind, i: usize, image: &'a str) -> impl FnMut() -> bool + 'a {
    let mut seen: Option<Arc<Kept>> = None;
    move || {
        let now = lock(&sb.pod).clone();
        if !seen.as_ref().is_some_and(|p| Arc::ptr_eq(p, &now)) {
            if !still(sb, kind, i, image) {
                return false;
            }
            seen = Some(now);
        }
        true
    }
}

/// Waits before a container is tried again from `image`, unless its pod stops, or has another
/// image for it: false then, what it failed for being of the one before.
pub(super) fn nap(sb: &Sandbox, kind: Kind, i: usize, image: &str, seconds: u64) -> bool {
    sb.others_start();
    let mut stays = stays(sb, kind, i, image);
    for _ in 0..seconds * 10 {
        if sb.stop.load(SeqCst) {
            break;
        }
        if !stays() {
            return false;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    true
}

/// Whether nothing need be asked of a registry: a checkpoint archive on this node (a path, to
/// restore: KEP-2008), or an image pulled before.
pub(super) fn here(rt: &Runtime, c: &Value) -> bool {
    let image = s(&c["image"]);
    image.starts_with('/') || rt.dir.join("images").join(format!("{}.root", oci::safe_name(image))).exists() && (c["imagePullPolicy"] != "Always" || image.contains("@sha256:"))
}

/// The root directory of the container's image, pulled if it must be, and the checkpoint to restore
/// over it, if the image is one.
pub(super) fn fetch(rt: &Runtime, sb: &Sandbox, pod: &Value, c: &Value, here: bool, gone: &dyn Fn() -> bool) -> Result<(PathBuf, Option<PathBuf>), String> {
    let (name, image) = (s(&c["name"]), s(&c["image"]));
    let local = image.starts_with('/');
    // Wanted from now on: the pull another pod began goes on though that pod stops
    // while this one waits its turn.
    let want = rt.want(image);
    if !here {
        sb.others_start();
    }
    let turn = (!here).then(|| rt.pull_gate.enter(critical(pod), &format!("pod {}: {name}: {image}", sb.key), gone));
    if matches!(turn, Some(None)) {
        return Err(GONE.into());
    }
    if !local {
        return want.pull(image, c["imagePullPolicy"] == "Always", pod, gone).map(|got| (got, None));
    }
    let (archive, cache) = (PathBuf::from(image), rt.dir.join("checkpoints"));
    let got = want.build(gone, move |_| crate::checkpoint::unpack(&archive, &cache))?;
    // Restored over the image it was taken from, which is pulled as any other. Not CRI-O's images of
    // a checkpoint: CRIU's images are trusted as root's own files are.
    let base = crate::checkpoint::base_image(&got)?;
    crate::telemetry::count("checkpoint_restores");
    info!("pod {}: {name}: {image} is a checkpoint of {base}: restored", sb.key);
    rt.want(&base).pull(&base, false, pod, gone).map(|b| (b, Some(got)))
}

/// The containers that run from another image than the one `pod` has for them: which, and by what
/// name. An init container is one of them only as a sidecar.
fn others(sb: &Sandbox, pod: &Value, mut each: impl FnMut(Kind, usize, &str, &mut CState)) {
    for (kind, list) in [(Kind::Sidecar, &sb.init), (Kind::Main, &sb.main)] {
        for (i, (st, c)) in lock(list).iter_mut().zip(pod["spec"][list_of(kind)].as_array().into_iter().flatten()).enumerate() {
            let runs = st.state["running"].is_object() && (kind == Kind::Main || c["restartPolicy"] == "Always");
            if runs && ran(st).is_some_and(|r| c["image"] != r) {
                each(kind, i, s(&c["name"]), st);
            }
        }
    }
}

/// Whether one is left to replace, or is being replaced.
pub(super) fn changed(sb: &Sandbox, pod: &Value) -> bool {
    let mut any = false;
    others(sb, pod, |_, _, _, _| any = true);
    any
}

/// Has each container that runs from another image than its pod has now replaced, in a thread of
/// its own.
pub(super) fn follow(rt: &Arc<Runtime>, sb: &Arc<Sandbox>, pod: &Value) {
    if !changed(sb, pod) {
        return;
    }
    let pids = lock(&sb.pids).clone();
    others(sb, pod, |kind, i, name, st| {
        let Some(pid) = pids.get(name).copied().filter(|_| st.swap == Swap::No) else { return };
        st.swap = Swap::Fetching;
        let (rt, sb, name) = (rt.clone(), sb.clone(), name.to_string());
        std::thread::spawn(move || replace(&rt, &sb, kind, i, &name, pid));
    });
}

/// Stops a container for it to start again from the image its pod has now. That one is pulled
/// first, while the container goes on; when it cannot be had, the container is stopped all the
/// same, as kubelet stops it, and its state says why.
fn replace(rt: &Runtime, sb: &Sandbox, kind: Kind, i: usize, name: &str, pid: u32) {
    let list = if kind == Kind::Sidecar { &sb.init } else { &sb.main };
    // Not once it ended by itself, or its pod stops.
    let runs = || !sb.stop.load(SeqCst) && lock(&sb.pids).get(name) == Some(&pid);
    let (pod, c) = loop {
        let pod = sb.pod();
        let c = pod["spec"][list_of(kind)][i].clone();
        let image = s(&c["image"]);
        {
            let mut l = lock(list);
            if ran(&l[i]) == Some(image) {
                info!("pod {}: {name}: its image is {image} again: it goes on", sb.key);
                l[i].swap = Swap::No;
                return;
            }
        }
        if !here(rt, &c) {
            event(&pod, Some((list_of(kind), name)), false, "Pulling", &format!("Pulling image \"{image}\""));
            let begun = Instant::now();
            match fetch(rt, sb, &pod, &c, false, &|| !runs()) {
                Ok(_) => event(&pod, Some((list_of(kind), name)), false, "Pulled", &format!("Successfully pulled image \"{image}\" in {:.3}s", begun.elapsed().as_secs_f64())),
                Err(e) => debug!("pod {}: {name}: {image}: {e}", sb.key),
            }
        }
        if still(sb, kind, i, image) {
            break (pod, c);
        }
    };
    {
        let mut l = lock(list);
        if !runs() {
            return;
        }
        l[i].swap = Swap::Stopping;
    }
    if let Err(e) = fs::write(sb.dir.join("c").join(name).join(MARK), "") {
        warn!("pod {}: {name}: {MARK}: {e}", sb.key);
    }
    info!("pod {}: {name}: its image is {} now: replaced", sb.key, s(&c["image"]));
    // kubelet's words.
    killing(sb, &pod, list_of(kind), name, &match kind {
        Kind::Sidecar => format!("Init container {name} definition changed"),
        _ => format!("Container {name} definition changed, will be restarted"),
    });
    let end = Instant::now() + Duration::from_secs(sb.grace.load(SeqCst) as u64);
    if c["lifecycle"]["preStop"].is_object() {
        hook(rt, sb, &c, &c["lifecycle"]["preStop"], end.saturating_duration_since(Instant::now()));
    }
    if runs() {
        ask_stop(sb, name, pid);
    }
    while runs() {
        if Instant::now() >= end {
            warn!("pod {}: {name}: grace period over, SIGKILL", sb.key);
            unsafe { libc::kill(pid as i32, libc::SIGKILL) };
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The `i`th container of a kind is gone: whether it was stopped for another image, and is started
/// again whatever its policy; and whether its pod has another for it, so that the back-off, which
/// is an image's, starts over.
pub(super) fn ended(sb: &Sandbox, kind: Kind, i: usize, name: &str) -> (bool, bool) {
    let pod = sb.pod();
    let marked = marked(&sb.dir.join("c").join(name));
    let mut l = lock(if kind == Kind::Main { &sb.main } else { &sb.init });
    let stopped = std::mem::take(&mut l[i].swap) == Swap::Stopping || marked;
    let other = stopped || ran(&l[i]).is_some_and(|r| pod["spec"][list_of(kind)][i]["image"] != r);
    if other {
        l[i].streak = 0;
    }
    (stopped, other)
}
